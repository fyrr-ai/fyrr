interface Service { void retry(int n); }
class Orders {
    static void retry(int n) {}
    static void retry(double n) {}
    static void run(Service svc) {
        /* π 🧪 */ retry(1);
        retry(2.5);
        svc.retry(3);
    }
}
