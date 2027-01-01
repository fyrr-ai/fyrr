try:
    from service import retry
except ImportError:
    from alternate import retry

handler = retry
