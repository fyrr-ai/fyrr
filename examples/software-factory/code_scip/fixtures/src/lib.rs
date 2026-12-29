mod a;
mod b;
use a::retry as rerun;
fn sample() {
    let _note = "Příliš 🧪"; rerun();
    b::retry();
    let f = a::retry;
    f();
    a::run();
}
