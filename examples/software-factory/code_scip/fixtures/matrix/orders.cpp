struct Service {
  virtual void retry(int) {}
  virtual void retry(double) {}
};
struct Child : Service {
  void retry(int) override {}
};
struct Client {
  static void retry(int) {}
  static void retry(double) {}
};
using Alias = Client;
void run(Service &svc) {
  Alias::retry(1);
  Client::retry(1.0);
  svc.retry(2);
  svc.retry(2.0);
  auto saved = static_cast<void (*)(double)>(&Alias::retry);
  saved(1);
}
