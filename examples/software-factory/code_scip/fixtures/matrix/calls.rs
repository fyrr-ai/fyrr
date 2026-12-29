struct Order;
struct Service;
mod b { pub fn retry() {} }
fn retry<T>() {}
impl Service {
    fn retry(&self) {}
    fn run(svc: Service) {
        let _note = "Příliš 🧪";
        b::retry();
        retry::<Order>();
        svc.retry();
        {
            use b::retry;
            let f = retry;
            f();
        }
    }
}
