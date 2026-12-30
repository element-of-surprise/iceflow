package config

import (
	"time"

	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// CatalogClock returns the catalog clock policy that cfg declares: Lifetimes.ExpiryUncertainty as its MaxUncertainty
// and the Clock bounds as the rest. Every Clock declaration must be present, which means a set ServerTimeError, a set
// MaxRateErrorPPM and a true HostSuspensionDisabled, and the policy must pass catalog.ClockPolicy.Validate, which
// also requires a nonnegative ServerTimeError and a positive MaxSampleAge. CatalogClock does not change cfg, measures
// no clock and grants nothing: the policy is only as sound as the deployment assertions it repeats. ctx is used only
// to classify errors.
//
// A missing or unusable declaration is a permanent CatRequest TypeInvalidArgument error. Load already applies these
// checks, so such an error means cfg was built or changed outside Load.
func CatalogClock(ctx context.Context, cfg ImConfig) (catalog.ClockPolicy, error) {
	return catalogClock(ctx, cfg.GetLifetimes().ExpiryUncertainty, cfg.GetClock())
}

// catalogClock implements CatalogClock for the expiry uncertainty and clock declaration of one configuration. It
// checks only the declarations whose absence the policy cannot represent and leaves every bound on their values to
// catalog.ClockPolicy.Validate, whose error it returns unchanged.
func catalogClock(ctx context.Context, uncertainty time.Duration, c ClockLimits) (catalog.ClockPolicy, error) {
	var errs []error
	if !c.ServerTimeError.IsSet() {
		errs = append(errs, errors.New("ServerTimeError is not declared"))
	}
	if !c.MaxRateErrorPPM.IsSet() {
		errs = append(errs, errors.New("MaxRateErrorPPM is not declared"))
	}
	if !c.HostSuspensionDisabled {
		errs = append(errs, errors.New("HostSuspensionDisabled is not asserted"))
	}
	if err := errors.Join(errs...); err != nil {
		return catalog.ClockPolicy{}, errors.ErrInvalidArgument(ctx, err)
	}
	p := catalog.ClockPolicy{
		MaxUncertainty:  uncertainty,
		ServerTimeError: time.Duration(c.ServerTimeError.V()),
		MaxRateErrorPPM: c.MaxRateErrorPPM.V(),
		MaxSampleAge:    c.MaxSampleAge,
	}
	if err := p.Validate(ctx); err != nil {
		return catalog.ClockPolicy{}, err
	}
	return p, nil
}
