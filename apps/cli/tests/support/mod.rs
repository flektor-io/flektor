use std::fmt::Display;

pub trait TestExpect<T> {
    fn test_expect(self, message: &str) -> T;
}

impl<T, E: Display> TestExpect<T> for Result<T, E> {
    fn test_expect(self, message: &str) -> T {
        match self {
            Ok(value) => value,
            Err(error) => panic!("{message}: {error}"),
        }
    }
}

impl<T> TestExpect<T> for Option<T> {
    fn test_expect(self, message: &str) -> T {
        match self {
            Some(value) => value,
            None => panic!("{message}"),
        }
    }
}
