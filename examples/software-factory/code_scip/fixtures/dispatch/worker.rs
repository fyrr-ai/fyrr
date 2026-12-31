pub fn retry() {}

pub trait Retry {
    fn retry(&self);
}

pub struct Worker;

impl Retry for Worker {
    fn retry(&self) {}
}

pub struct Backup;

impl Retry for Backup {
    fn retry(&self) {}
}
