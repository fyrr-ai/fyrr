mod worker;
pub use worker::{retry as rerun, Backup, Retry, Worker};

pub fn run(service: &dyn Retry) {
    rerun();
    let _callback = ("café 🧪", Worker::retry);
    service.retry();
}
