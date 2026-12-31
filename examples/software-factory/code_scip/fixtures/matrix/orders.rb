class Orders
  def send_order(n); end
  def run(svc)
    # π 🧪
    send_order(1)
    svc.send_order(2)
  end
end
