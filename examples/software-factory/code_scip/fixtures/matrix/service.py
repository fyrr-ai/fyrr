def retry(order):
    return order


class Service:
    def run(self, order):
        return retry(order)


def start(svc, order):
    svc.run(order)
    f = retry
    return f(order)
