protocol Service { func retry(_ n: Int) }
func retry(_ n: Int) {}
func retry(_ n: Double) {}
func run(_ svc: Service) {
    /* π 🧪 */ retry(1)
    retry(2.5)
    svc.retry(3)
}
