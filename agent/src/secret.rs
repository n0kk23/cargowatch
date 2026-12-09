use std::fmt;

use serde::{Serialize, Serializer};

const HIDDEN: &str = "[Hidden]";

/// Redacts values in formatted and serialized output while keeping the original storage.
#[repr(transparent)]
#[derive(PartialEq, Eq)]
pub(crate) struct Secret<T>(T);

impl<T> Secret<T> {
    pub(crate) fn new(value: T) -> Self {
        Self(value)
    }

    pub(crate) fn reveal(&self) -> &T {
        &self.0
    }
}

impl<T> fmt::Display for Secret<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(HIDDEN)
    }
}

impl<T> fmt::Debug for Secret<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, formatter)
    }
}

impl<T> Serialize for Secret<T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(HIDDEN)
    }
}

#[cfg(test)]
mod tests {
    use std::mem::{align_of, size_of};

    use super::*;

    #[test]
    fn masks_formatted_and_nested_serialized_values() {
        let secret = Secret::new(String::from("example-password"));
        assert_eq!(format!("{secret}"), HIDDEN);
        assert_eq!(format!("{secret:?}"), HIDDEN);
        assert_eq!(format!("{secret:#?}"), HIDDEN);
        assert_eq!(
            serde_json::to_value([secret]).unwrap(),
            serde_json::json!([HIDDEN])
        );
    }

    #[test]
    fn preserves_layout_storage_and_value_equality() {
        assert_eq!(size_of::<Secret<String>>(), size_of::<String>());
        assert_eq!(align_of::<Secret<String>>(), align_of::<String>());
        assert_eq!(size_of::<Secret<Vec<u8>>>(), size_of::<Vec<u8>>());
        assert_eq!(align_of::<Secret<Vec<u8>>>(), align_of::<Vec<u8>>());

        let value = String::from("example-password");
        let address = value.as_ptr();
        let secret = Secret::new(value);
        assert_eq!(secret.reveal().as_ptr(), address);
        assert_eq!(secret, Secret::new(String::from("example-password")));
        assert_ne!(secret, Secret::new(String::from("updated-password")));

        let key = vec![1_u8, 2, 3];
        let address = key.as_ptr();
        let key = Secret::new(key);
        assert_eq!(key.reveal().as_ptr(), address);
    }
}
