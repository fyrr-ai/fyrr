#include "meter.h"

/* měř */ int retry(int x) { return x + 1; }

int run(int x) {
  int (*fn_ptr)(int) = &retry;
  return /* π */ retry(x) + fn_ptr(x);
}
