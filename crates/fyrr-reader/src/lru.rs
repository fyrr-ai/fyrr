//! Recency order shared by the reader's caches. Each cache decides which
//! entries it may evict and when to release their memory permits.
use std::borrow::Borrow;
use std::collections::HashMap;
use std::hash::Hash;

struct Node<K, V> {
    key: K,
    value: V,
    prev: Option<usize>,
    next: Option<usize>,
}

pub(crate) struct Lru<K, V> {
    index: HashMap<K, usize>,
    nodes: Vec<Option<Node<K, V>>>,
    free: Vec<usize>,
    oldest: Option<usize>,
    newest: Option<usize>,
}

impl<K, V> Default for Lru<K, V> {
    fn default() -> Self {
        Self {
            index: HashMap::new(),
            nodes: Vec::new(),
            free: Vec::new(),
            oldest: None,
            newest: None,
        }
    }
}

impl<K: Clone + Eq + Hash, V> Lru<K, V> {
    pub(crate) fn len(&self) -> usize {
        self.index.len()
    }

    #[cfg(test)]
    pub(crate) fn backing_capacity(&self) -> usize {
        self.nodes.capacity() + self.free.capacity() + self.index.capacity()
    }

    #[cfg(test)]
    pub(crate) fn contains_key(&self, key: &K) -> bool {
        self.index.contains_key(key)
    }

    fn node(&self, slot: usize) -> &Node<K, V> {
        self.nodes[slot].as_ref().expect("linked slot")
    }

    fn node_mut(&mut self, slot: usize) -> &mut Node<K, V> {
        self.nodes[slot].as_mut().expect("linked slot")
    }

    fn unlink(&mut self, slot: usize) {
        let Node { prev, next, .. } = *self.node(slot);
        match prev {
            Some(p) => self.node_mut(p).next = next,
            None => self.oldest = next,
        }
        match next {
            Some(n) => self.node_mut(n).prev = prev,
            None => self.newest = prev,
        }
    }

    fn append(&mut self, slot: usize) {
        let prev = self.newest.replace(slot);
        match prev {
            Some(p) => self.node_mut(p).next = Some(slot),
            None => self.oldest = Some(slot),
        }
        let node = self.node_mut(slot);
        node.prev = prev;
        node.next = None;
    }

    pub(crate) fn get<Q: Eq + Hash + ?Sized>(&mut self, key: &Q) -> Option<&V>
    where
        K: Borrow<Q>,
    {
        let slot = *self.index.get(key)?;
        if self.newest != Some(slot) {
            self.unlink(slot);
            self.append(slot);
        }
        Some(&self.node(slot).value)
    }

    /// The caller has either missed the key or removed the previous value.
    pub(crate) fn insert_new(&mut self, key: K, value: V) {
        let slot = self.free.pop().unwrap_or_else(|| {
            self.nodes.push(None);
            self.nodes.len() - 1
        });
        let previous = self.index.insert(key.clone(), slot);
        assert!(previous.is_none(), "duplicate cache entry");
        self.nodes[slot] = Some(Node {
            key,
            value,
            prev: None,
            next: None,
        });
        self.append(slot);
    }

    fn remove_slot(&mut self, slot: usize) -> V {
        self.unlink(slot);
        let node = self.nodes[slot].take().expect("linked slot");
        self.index.remove(&node.key);
        self.free.push(slot);
        node.value
    }

    pub(crate) fn pop_oldest(&mut self) -> Option<V> {
        Some(self.remove_slot(self.oldest?))
    }

    pub(crate) fn peek<Q: Eq + Hash + ?Sized>(&self, key: &Q) -> Option<&V>
    where
        K: Borrow<Q>,
    {
        Some(&self.node(*self.index.get(key)?).value)
    }

    pub(crate) fn remove<Q: Eq + Hash + ?Sized>(&mut self, key: &Q) -> Option<V>
    where
        K: Borrow<Q>,
    {
        Some(self.remove_slot(*self.index.get(key)?))
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = (&K, &V)> {
        let mut cursor = self.oldest;
        std::iter::from_fn(move || {
            let node = self.node(cursor?);
            cursor = node.next;
            Some((&node.key, &node.value))
        })
    }

    /// Scan once from oldest to newest, leaving skipped entries in place.
    /// Dropping the iterator leaves the unvisited suffix untouched.
    pub(crate) fn extract_if(
        &mut self,
        mut take: impl FnMut(&K, &V) -> bool,
    ) -> impl Iterator<Item = V> {
        let mut cursor = self.oldest;
        std::iter::from_fn(move || {
            loop {
                let slot = cursor?;
                let node = self.node(slot);
                cursor = node.next;
                if take(&node.key, &node.value) {
                    return Some(self.remove_slot(slot));
                }
            }
        })
    }
}
