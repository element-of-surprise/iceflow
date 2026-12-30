// Package required checks the presence of interface values without invoking their methods.
package required

import "reflect"

// Missing reports whether value is nil, including a typed nil held in an interface.
// A non-nil value need not be valid or initialized.
func Missing(value any) bool {
	v := reflect.ValueOf(value)
	switch v.Kind() {
	case reflect.Invalid:
		return true
	case reflect.Pointer, reflect.Func, reflect.Map, reflect.Slice, reflect.Chan:
		return v.IsNil()
	}
	return false
}
