use std::io;
use std::os::unix::fs::MetadataExt;
use std::path::Path;

use tokio::fs::{self, File};
use tokio::io::{AsyncBufReadExt, AsyncSeekExt, BufReader, SeekFrom};

use crate::ingest::batch::MAX_PAYLOAD_BYTES;

pub(super) enum ReadLine {
    Complete,
    Oversized,
    Pending,
}

#[derive(Default)]
pub(super) struct Export {
    file: Option<OpenExport>,
    oversized: bool,
}

struct OpenExport {
    reader: BufReader<File>,
    device: u64,
    inode: u64,
    offset: u64,
}

impl Export {
    pub(super) async fn read_line(
        &mut self,
        path: &Path,
        line: &mut Vec<u8>,
    ) -> io::Result<ReadLine> {
        loop {
            let file = if let Some(file) = &mut self.file {
                file
            } else {
                let metadata = match fs::metadata(path).await {
                    Ok(metadata) => metadata,
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {
                        return Ok(ReadLine::Pending);
                    }
                    Err(error) => return Err(error),
                };
                if !metadata.is_file() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "expected a regular export file",
                    ));
                }
                let file = match File::open(path).await {
                    Ok(file) => file,
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {
                        return Ok(ReadLine::Pending);
                    }
                    Err(error) => return Err(error),
                };
                let metadata = file.metadata().await?;
                if !metadata.is_file() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "expected a regular export file",
                    ));
                }
                self.file.insert(OpenExport {
                    reader: BufReader::new(file),
                    device: metadata.dev(),
                    inode: metadata.ino(),
                    offset: 0,
                })
            };

            let bytes = file.reader.fill_buf().await?;
            if bytes.is_empty() {
                let metadata = match fs::metadata(path).await {
                    Ok(metadata) => metadata,
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {
                        return Ok(ReadLine::Pending);
                    }
                    Err(error) => return Err(error),
                };
                if (metadata.dev(), metadata.ino()) != (file.device, file.inode) {
                    if file.reader.get_ref().metadata().await?.len() > file.offset {
                        continue;
                    }
                    self.file = None;
                } else if metadata.len() < file.offset {
                    file.reader.seek(SeekFrom::Start(0)).await?;
                    file.offset = 0;
                } else {
                    return Ok(ReadLine::Pending);
                }
                line.clear();
                self.oversized = false;
                continue;
            }

            let newline = bytes.iter().position(|&byte| byte == b'\n');
            // The newline position is in this buffer, so length is at most bytes.len().
            let length = newline.unwrap_or(bytes.len());
            if line.len() + length > MAX_PAYLOAD_BYTES {
                line.clear();
                self.oversized = true;
            }
            if !self.oversized {
                line.extend_from_slice(&bytes[..length]);
            }
            let consumed = length + usize::from(newline.is_some());
            file.reader.consume(consumed);
            file.offset += consumed as u64;

            if newline.is_some() {
                return Ok(if std::mem::take(&mut self.oversized) {
                    ReadLine::Oversized
                } else {
                    ReadLine::Complete
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use tokio::io::AsyncWriteExt;

    use super::*;

    #[tokio::test]
    async fn test_follows_partial_lines_and_renamed_exports() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("tetragon.log");
        let mut export = Export::default();
        let mut line = Vec::new();
        assert!(matches!(
            export.read_line(&path, &mut line).await?,
            ReadLine::Pending
        ));

        let mut rng = fastrand::Rng::with_seed(1);
        let first = format!("event-{:x}", rng.u64(..));
        let last = format!("event-{:x}", rng.u64(..));
        let next = format!("event-{:x}", rng.u64(..));
        let mut writer = File::create(&path).await?;
        writer.write_all(first.as_bytes()).await?;
        writer.flush().await?;
        assert!(matches!(
            export.read_line(&path, &mut line).await?,
            ReadLine::Pending
        ));

        let suffix = format!(" line\n{last}\n");
        writer.write_all(suffix.as_bytes()).await?;
        writer.flush().await?;
        fs::rename(&path, dir.path().join("tetragon-rotated.log")).await?;
        fs::write(&path, format!("{next}\n")).await?;

        for expected in [format!("{first} line"), last, next] {
            assert!(matches!(
                export.read_line(&path, &mut line).await?,
                ReadLine::Complete
            ));
            assert_eq!(line, expected.as_bytes());
            line.clear();
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_skips_oversized_lines_and_recovers() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("tetragon.log");
        let mut rng = fastrand::Rng::with_seed(2);
        let mut data = vec![rng.u8(b'a'..=b'z'); MAX_PAYLOAD_BYTES + 1];
        let next = format!("event-{:x}", rng.u64(..));
        data.extend_from_slice(format!("\n{next}\n").as_bytes());
        fs::write(&path, data).await?;

        let mut export = Export::default();
        let mut line = Vec::new();
        assert!(matches!(
            export.read_line(&path, &mut line).await?,
            ReadLine::Oversized
        ));
        assert_eq!(line.as_slice(), b"");
        assert!(matches!(
            export.read_line(&path, &mut line).await?,
            ReadLine::Complete
        ));
        assert_eq!(line, next.as_bytes());
        Ok(())
    }
}
