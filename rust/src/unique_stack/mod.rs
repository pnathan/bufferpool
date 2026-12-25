//! A stack data structure with uniqueness guarantees.
//!
//! [`UniqueStack`] maintains a collection of items where each item appears
//! at most once. Pushing an existing item moves it to the top (most recently
//! used position). This is used by the buffer pool for LRU tracking.

use std::collections::HashSet;
use std::hash::Hash;

/// A stack that guarantees each element appears at most once.
///
/// When an element is pushed that already exists, it is removed from its
/// current position and re-pushed at the top. This makes `UniqueStack` suitable
/// for LRU (least-recently-used) tracking where accessing an item moves it
/// to the most-recently-used position.
///
/// # Examples
///
/// ```
/// use bufferpool::unique_stack::UniqueStack;
///
/// let mut stack = UniqueStack::new();
/// stack.push(1);
/// stack.push(2);
/// stack.push(3);
/// assert_eq!(stack.top(), Some(3));
/// assert_eq!(stack.bottom(), Some(1));
///
/// // Re-pushing an existing element moves it to the top
/// stack.push(1);
/// assert_eq!(stack.top(), Some(1));
/// assert_eq!(stack.len(), 3); // Still 3 elements, no duplicates
/// ```
pub struct UniqueStack<T> {
    order: Vec<T>,
    unique: HashSet<T>,
}

impl<T> UniqueStack<T>
where
    T: Eq + PartialEq + Hash + Clone,
{
    /// Creates a new, empty `UniqueStack`.
    pub fn new() -> UniqueStack<T> {
        UniqueStack {
            order: Vec::new(),
            unique: HashSet::new(),
        }
    }

    /// Pushes an item onto the top of the stack.
    ///
    /// If the item already exists, it is first removed from its current
    /// position, then pushed at the top. This ensures uniqueness while
    /// updating the recency order.
    pub fn push(&mut self, item: T) {
        if self.unique.contains(&item) {
            let idx = self.order.iter().position(|x| *x == item).unwrap();
            self.order.remove(idx);
        }
        let i = item.clone();
        self.unique.insert(i);
        self.order.push(item);
    }

    /// Removes an item from the stack.
    ///
    /// If the item does not exist, this is a no-op.
    pub fn delete(&mut self, item: T) {
        if self.unique.contains(&item) {
            let idx = self.order.iter().position(|x| *x == item).unwrap();
            self.order.remove(idx);
            self.unique.remove(&item);
        }
    }

    /// Removes and returns the top (most recently pushed) item.
    ///
    /// Returns `None` if the stack is empty.
    pub fn pop(&mut self) -> Option<T> {
        let item = self.order.pop();
        if let Some(x) = item.clone() {
            self.unique.remove(&x);
        }
        item
    }

    /// Returns a clone of the top (most recently pushed) item without removing it.
    ///
    /// Returns `None` if the stack is empty.
    pub fn top(&self) -> Option<T> {
        self.order.last().map(|x| (*x).clone())
    }

    /// Returns a clone of the bottom (least recently pushed) item without removing it.
    ///
    /// Returns `None` if the stack is empty.
    pub fn bottom(&self) -> Option<T> {
        self.order.first().map(|x| (*x).clone())
    }

    /// Returns a copy of all items, ordered from bottom to top.
    pub fn order(&self) -> Vec<T> {
        self.order.iter().map(|x| (*x).clone()).collect()
    }

    /// Returns `true` if the item exists in the stack.
    pub fn contains(&self, item: &T) -> bool {
        self.unique.contains(item)
    }

    /// Returns the number of items in the stack.
    pub fn len(&self) -> u64 {
        self.order.len() as u64
    }

    /// Returns `true` if the stack contains no items.
    pub fn is_empty(&self) -> bool {
        self.order.is_empty()
    }
}

impl<T> Default for UniqueStack<T>
where
    T: Eq + PartialEq + Hash + Clone,
{
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_push() {
        let mut stack = UniqueStack::new();
        stack.push(1);
        stack.push(2);
        stack.push(3);
        assert_eq!(stack.len(), 3);
        assert_eq!(stack.top(), Some(3));
        assert_eq!(stack.bottom(), Some(1));
    }

    #[test]
    fn test_pop() {
        let mut stack = UniqueStack::new();
        stack.push(1);
        stack.push(2);
        stack.push(3);
        assert_eq!(stack.pop(), Some(3));
        assert_eq!(stack.len(), 2);
        assert_eq!(stack.top(), Some(2));
        assert_eq!(stack.bottom(), Some(1));
    }

    #[test]
    fn test_contains() {
        let mut stack = UniqueStack::new();
        stack.push(1);
        stack.push(2);
        stack.push(3);
        assert!(stack.contains(&1));
        assert!(stack.contains(&2));
        assert!(stack.contains(&3));
        assert!(!stack.contains(&4));
    }

    #[test]
    fn test_push_duplicate() {
        let mut stack = UniqueStack::new();
        stack.push(1);
        stack.push(2);
        stack.push(3);
        stack.push(2);
        assert_eq!(stack.len(), 3);
        assert_eq!(stack.top(), Some(2));
        assert_eq!(stack.bottom(), Some(1));
    }

    #[test]
    fn test_pop_duplicate() {
        let mut stack = UniqueStack::new();
        stack.push(1);
        stack.push(2);
        stack.push(3);
        stack.push(2);
        assert_eq!(stack.pop(), Some(2));
        assert_eq!(stack.len(), 2);
        assert_eq!(stack.top(), Some(3));
        assert_eq!(stack.bottom(), Some(1));
    }

    #[test]
    fn test_delete() {
        let mut stack = UniqueStack::new();
        stack.push(1);
        stack.push(2);
        stack.push(3);
        stack.delete(2);
        assert_eq!(stack.len(), 2);
        assert_eq!(stack.top(), Some(3));
        assert_eq!(stack.bottom(), Some(1));
        stack.delete(3);
        assert!(!stack.contains(&3));
        assert_eq!(stack.len(), 1);
        stack.delete(1);
        assert!(!stack.contains(&1));
        assert_eq!(stack.len(), 0);
    }

    #[test]
    fn test_is_empty() {
        let mut stack = UniqueStack::new();
        assert!(stack.is_empty());
        assert_eq!(stack.len(), 0);

        stack.push(1);
        assert!(!stack.is_empty());
        assert_eq!(stack.len(), 1);

        stack.pop();
        assert!(stack.is_empty());
        assert_eq!(stack.len(), 0);
    }

    #[test]
    fn test_default() {
        let stack: UniqueStack<i32> = UniqueStack::default();
        assert!(stack.is_empty());
        assert_eq!(stack.len(), 0);
    }

    #[test]
    fn test_delete_nonexistent() {
        let mut stack = UniqueStack::new();
        stack.push(1);
        stack.push(2);

        // Deleting non-existent element should not change the stack
        stack.delete(99);
        assert_eq!(stack.len(), 2);
        assert!(stack.contains(&1));
        assert!(stack.contains(&2));
    }

    #[test]
    fn test_pop_empty() {
        let mut stack = UniqueStack::<i32>::new();
        assert_eq!(stack.pop(), None);
        assert_eq!(stack.top(), None);
        assert_eq!(stack.bottom(), None);
        assert!(stack.is_empty());
    }
}
