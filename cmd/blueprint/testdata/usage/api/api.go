package api

func Used()          {}
func TestOnly()      {}
func BlankOnly()     {}
func FrameworkOnly() {}
func Unused()        {}

type Service interface{ Apply() }
type Implementation struct{}

func (Implementation) Apply() {}
