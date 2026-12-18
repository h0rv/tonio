use std::collections::VecDeque;

/// Keep the buffer that owns an in-flight send in the connection. Allocate a queue
/// only if the application writes again before that send finishes.
pub(crate) struct SendQueue<T> {
    first: Option<T>,
    more: Option<Box<VecDeque<T>>>,
}

impl<T> Default for SendQueue<T> {
    fn default() -> Self {
        Self { first: None, more: None }
    }
}

impl<T> SendQueue<T> {
    pub(crate) fn front(&self) -> Option<&T> {
        self.first.as_ref()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.first.is_none()
    }

    pub(crate) fn len(&self) -> usize {
        usize::from(self.first.is_some()) + self.more.as_deref().map_or(0, VecDeque::len)
    }

    pub(crate) fn push_back(&mut self, item: T) {
        if self.first.is_none() {
            self.first = Some(item);
        } else {
            self.more.get_or_insert_default().push_back(item);
        }
    }

    pub(crate) fn pop_front(&mut self) -> Option<T> {
        let next = self.more.as_deref_mut().and_then(VecDeque::pop_front);
        std::mem::replace(&mut self.first, next)
    }

    pub(crate) fn pop_back(&mut self) -> Option<T> {
        if let Some(last) = self.more.as_deref_mut().and_then(VecDeque::pop_back) {
            return Some(last);
        }
        self.first.take()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn isolated_sends_never_allocate_a_tail() {
        let mut q = SendQueue::default();
        for i in 0..100 {
            q.push_back(i);
            assert_eq!(q.pop_front(), Some(i));
            assert!(q.more.is_none());
        }
    }

    #[test]
    fn completions_and_cancellations_match_a_deque() {
        for mut ops in 0..3_u32.pow(8) {
            let mut q = SendQueue::default();
            let mut reference = VecDeque::new();
            for value in 0..8 {
                match ops % 3 {
                    0 => {
                        q.push_back(value);
                        reference.push_back(value);
                    }
                    1 => assert_eq!(q.pop_front(), reference.pop_front()),
                    _ => assert_eq!(q.pop_back(), reference.pop_back()),
                }
                ops /= 3;
                assert_eq!(q.front(), reference.front());
                assert_eq!(q.len(), reference.len());
                assert_eq!(q.is_empty(), reference.is_empty());
            }
            while let Some(item) = reference.pop_front() {
                assert_eq!(q.pop_front(), Some(item));
            }
            assert!(q.is_empty());
        }
    }
}
