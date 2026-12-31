def retry(order):
    return order


class Service:
    def run(self, order):
        return retry(order)


def start(svc: Service, order):
    svc.run(order)
    f = retry
    return f(order)


class Inherited(Service):
    pass


class Override(Service):
    def run(self, order):
        return -order


def methods():
    return Inherited.run, Override.run
