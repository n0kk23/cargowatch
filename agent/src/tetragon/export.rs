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
            if self.file.is_none() {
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
                self.file = Some(OpenExport {
                    reader: BufReader::new(file),
                    device: metadata.dev(),
                    inode: metadata.ino(),
                    offset: 0,
                });
            }

            let file = self.file.as_mut().expect("the export was opened");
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
    async fn follows_partial_lines_and_renamed_exports() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("tetragon.log");
        let mut export = Export::default();
        let mut line = Vec::new();
        assert!(matches!(
            export.read_line(&path, &mut line).await.unwrap(),
            ReadLine::Pending
        ));

        let mut writer = File::create(&path).await.unwrap();
        writer.write_all(b"first").await.unwrap();
        writer.flush().await.unwrap();
        assert!(matches!(
            export.read_line(&path, &mut line).await.unwrap(),
            ReadLine::Pending
        ));

        writer.write_all(b" line\nlast\n").await.unwrap();
        writer.flush().await.unwrap();
        fs::rename(&path, dir.path().join("tetragon-rotated.log"))
            .await
            .unwrap();
        fs::write(&path, b"next\n").await.unwrap();

        for expected in ["first line", "last", "next"] {
            assert!(matches!(
                export.read_line(&path, &mut line).await.unwrap(),
                ReadLine::Complete
            ));
            assert_eq!(line, expected.as_bytes());
            line.clear();
        }
    }

    #[tokio::test]
    async fn skips_oversized_lines_and_recovers() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("tetragon.log");
        let mut data = vec![b'a'; MAX_PAYLOAD_BYTES + 1];
        data.extend_from_slice(b"\nnext\n");
        fs::write(&path, data).await.unwrap();

        let mut export = Export::default();
        let mut line = Vec::new();
        assert!(matches!(
            export.read_line(&path, &mut line).await.unwrap(),
            ReadLine::Oversized
        ));
        assert!(line.is_empty());
        assert!(matches!(
            export.read_line(&path, &mut line).await.unwrap(),
            ReadLine::Complete
        ));
        assert_eq!(line, b"next");
    }
}
