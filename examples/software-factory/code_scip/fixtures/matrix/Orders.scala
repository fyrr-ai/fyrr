trait Service { def retry(n: Int): Unit }
class Orders {
  private def retry(n: Int): Unit = ()
  private def retry(n: Double): Unit = ()
  def run(svc: Service): Unit = {
    /* π 🧪 */ retry(1)
    retry(2.5)
    svc.retry(3)
  }
}
