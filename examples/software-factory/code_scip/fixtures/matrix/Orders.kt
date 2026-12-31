interface Service { fun retry(n: Int); }
fun retry(n: Int) {}
fun retry(n: Double) {}
fun run(svc: Service) {
    /* π 🧪 */ retry(1)
    retry(2.5)
    svc.retry(3)
}
