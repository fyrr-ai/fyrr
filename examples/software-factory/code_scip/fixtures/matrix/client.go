package client

type Runner interface {
	Retry(int) int
}

/* měř */
func retry(x int) int { return x + 1 }

func helper(x int) int { return /* π */ retry(x) }

func Run(runner Runner, x int) int {
	fn := retry
	_ = fn
	return /* π */ helper(x) + runner.Retry(x)
}
