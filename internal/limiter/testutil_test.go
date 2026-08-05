package limiter

import "os"

func envOrEmpty(k string) string { return os.Getenv(k) }
