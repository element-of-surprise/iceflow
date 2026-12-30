package consumer

import "example.test/usage/api"

var _ api.Service = api.Implementation{}

func Run() {
	api.Used()
	_ = api.BlankOnly
	var service api.Service = api.Implementation{}
	service.Apply()
	Unused()
}

// Same spelling as api.Unused, but a different type-checker object.
func Unused() {}
