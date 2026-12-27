//! Shared, copy-on-write ownership for large execution snapshot subtrees.

use std::borrow::Borrow;
use std::fmt::{Debug, Formatter, Result as FmtResult};
use std::hash::{Hash, Hasher};
use std::ops::{Deref, DerefMut};
use std::sync::Arc;

use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// A value shared between snapshot copies until one of them writes to it.
///
/// Cloning increments a reference count instead of copying the value. Reading goes through
/// `Deref`. Writing goes through `DerefMut`, which copies the value only when another snapshot
/// still shares it, so a transition pays only for the subtrees it changes. Serialization,
/// equality, ordering, and hashing are those of the wrapped value.
pub struct CopyOnWrite<T>(Arc<T>);

impl<T> CopyOnWrite<T> {
    /// Wraps an owned value.
    pub fn new(value: T) -> Self {
        Self(Arc::new(value))
    }

    /// Returns whether two handles share the same allocation.
    pub fn ptr_eq(left: &Self, right: &Self) -> bool {
        Arc::ptr_eq(&left.0, &right.0)
    }
}

impl<T: Clone> CopyOnWrite<T> {
    /// Returns the owned value, copying it only when another handle still shares it.
    pub fn into_inner(self) -> T {
        Arc::unwrap_or_clone(self.0)
    }
}

impl<T> Clone for CopyOnWrite<T> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<T> Deref for CopyOnWrite<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.0
    }
}

impl<T: Clone> DerefMut for CopyOnWrite<T> {
    fn deref_mut(&mut self) -> &mut T {
        Arc::make_mut(&mut self.0)
    }
}

impl<T> AsRef<T> for CopyOnWrite<T> {
    fn as_ref(&self) -> &T {
        &self.0
    }
}

impl<T> Borrow<T> for CopyOnWrite<T> {
    fn borrow(&self) -> &T {
        &self.0
    }
}

impl<T: Default> Default for CopyOnWrite<T> {
    fn default() -> Self {
        Self::new(T::default())
    }
}

impl<T> From<T> for CopyOnWrite<T> {
    fn from(value: T) -> Self {
        Self::new(value)
    }
}

impl<T: Debug> Debug for CopyOnWrite<T> {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        self.0.fmt(formatter)
    }
}

impl<T: PartialEq> PartialEq for CopyOnWrite<T> {
    fn eq(&self, other: &Self) -> bool {
        Self::ptr_eq(self, other) || *self.0 == *other.0
    }
}

impl<T: PartialEq> PartialEq<T> for CopyOnWrite<T> {
    fn eq(&self, other: &T) -> bool {
        *self.0 == *other
    }
}

impl<T: Eq> Eq for CopyOnWrite<T> {}

impl<T: Hash> Hash for CopyOnWrite<T> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.0.hash(state);
    }
}

impl<T: Serialize> Serialize for CopyOnWrite<T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.0.serialize(serializer)
    }
}

impl<'de, T: Deserialize<'de>> Deserialize<'de> for CopyOnWrite<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        T::deserialize(deserializer).map(Self::new)
    }
}

impl<'a, T> IntoIterator for &'a CopyOnWrite<T>
where
    &'a T: IntoIterator,
{
    type Item = <&'a T as IntoIterator>::Item;
    type IntoIter = <&'a T as IntoIterator>::IntoIter;

    fn into_iter(self) -> Self::IntoIter {
        self.0.as_ref().into_iter()
    }
}

impl<'a, T: Clone> IntoIterator for &'a mut CopyOnWrite<T>
where
    &'a mut T: IntoIterator,
{
    type Item = <&'a mut T as IntoIterator>::Item;
    type IntoIter = <&'a mut T as IntoIterator>::IntoIter;

    fn into_iter(self) -> Self::IntoIter {
        Arc::make_mut(&mut self.0).into_iter()
    }
}

impl<T: Clone + IntoIterator> IntoIterator for CopyOnWrite<T> {
    type Item = T::Item;
    type IntoIter = T::IntoIter;

    fn into_iter(self) -> Self::IntoIter {
        self.into_inner().into_iter()
    }
}

impl<A, T: FromIterator<A>> FromIterator<A> for CopyOnWrite<T> {
    fn from_iter<I: IntoIterator<Item = A>>(iter: I) -> Self {
        Self::new(T::from_iter(iter))
    }
}

impl<A, T: Clone + Extend<A>> Extend<A> for CopyOnWrite<T> {
    fn extend<I: IntoIterator<Item = A>>(&mut self, iter: I) {
        Arc::make_mut(&mut self.0).extend(iter);
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use serde_json::{Value, json};

    use super::CopyOnWrite;

    #[test]
    fn clone_shares_until_a_write_copies() {
        // Arrange
        let mut original = CopyOnWrite::new(BTreeMap::from([("a".to_owned(), 1)]));
        let shared = original.clone();

        // Act
        let shared_before_write = CopyOnWrite::ptr_eq(&original, &shared);
        original.insert("b".to_owned(), 2);

        // Assert
        assert!(shared_before_write);
        assert!(!CopyOnWrite::ptr_eq(&original, &shared));
        assert_eq!(shared.len(), 1);
        assert_eq!(original.len(), 2);
    }

    #[test]
    fn unshared_write_keeps_the_allocation() {
        // Arrange
        let mut initial = Vec::with_capacity(2);
        initial.push(1);
        let mut value = CopyOnWrite::new(initial);
        let before = value.as_ptr();

        // Act
        value.push(2);

        // Assert
        assert_eq!(value.as_ptr(), before);
        assert_eq!(*value, vec![1, 2]);
    }

    #[test]
    fn serialization_is_that_of_the_wrapped_value() {
        // Arrange
        let map = BTreeMap::from([("k".to_owned(), json!({"x": 1}))]);
        let wrapped = CopyOnWrite::new(map.clone());

        // Act
        let encoded = serde_json::to_value(&wrapped).expect("serialize wrapped value");
        let decoded: CopyOnWrite<BTreeMap<String, Value>> =
            serde_json::from_value(encoded.clone()).expect("deserialize wrapped value");

        // Assert
        assert_eq!(
            encoded,
            serde_json::to_value(&map).expect("serialize plain value")
        );
        assert_eq!(decoded, map);
    }
}
