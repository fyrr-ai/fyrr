import client
import compat

try:
    import service as source
    from service import retry as model
    from service import retry as module
    from service import retry as work
except ImportError:
    import alternate as module
    import alternate as source

    class model:
        pass

    def work():
        return 0


values = work, model, module, compat.retry, source.retry


def forward(x: "model"):
    pass


def retry():
    return 3


from alternate import retry  # noqa: E402, F811

saved = retry


def callbacks():
    return client.pick, client.hidden
