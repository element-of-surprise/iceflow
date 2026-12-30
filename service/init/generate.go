// Package goinit owns Iceflow initialization and shutdown policy.
package goinit

//go:generate sh -c "go tool github.com/gostdlib/base/init/geninit -pkg goinit -init Service > init.go && gofmt -w init.go"
