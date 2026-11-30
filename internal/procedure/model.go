// Package procedure loads and validates active procedure and module YAML,
// compiles its CEL expressions through internal/celenv, and returns the closed
// model executed by runner. Loading occurs once during startup and errors name
// the affected file.
// See openspec/specs/procedure-runtime/design.md, "Implementation map".
// See openspec/specs/procedure-runtime/spec.md, PRC-1, PRC-3, PRC-4, and PRC-7.
package procedure

import "github.com/askripe/aegis/internal/celenv"

// These are the complete current step types.
// See openspec/specs/procedure-runtime/spec.md, PRC-9.
const (
	DoAssert       = "assert"
	DoCompute      = "compute"
	DoStoreGet     = "store_get"
	DoStorePut     = "store_put"
	DoPublishEvent = "publish_event"
	DoEmit         = "emit"
	DoCreateTicket = "create_ticket"
	DoComment      = "comment"
	DoGetTicket    = "get_ticket"
	DoLog          = "log"
	DoIf           = "if"
	DoStop         = "stop"
	DoCall         = "call"
	DoReturn       = "return"
)

// These are the only store names available to procedure steps.
// See openspec/specs/procedure-runtime/spec.md, PRC-13.
const (
	StoreRecords = "records" // the bucket aegis_records
	StoreData    = "data"    // the bucket aegis
)

// The write modes of store_put.
const (
	ModeOverwrite    = "overwrite"
	ModeCreate       = "create"
	ModeCreateOrKeep = "create_or_keep"
)

// The absent rules of store_get.
const (
	AbsentNull  = "null"
	AbsentError = "error"
)

// Set is the result of one load: every procedure and module of the directory.
type Set struct {
	// Dir is the procedures directory that was loaded.
	Dir string
	// Procedures in the order of their file names.
	Procedures []*Procedure
	// Modules by module name.
	Modules map[string]*Module
}

// Procedure is one procedure file.
type Procedure struct {
	File string // path of the file
	Name string // procedure name; for a bus trigger also the durable consumer name
	// Exactly one of Subject (bus trigger) and HTTPPath (HTTP trigger) is set.
	Subject  string
	HTTPPath string
	Use      []string // the modules listed in use, in file order
	// ErrorPrefix is written with ": " before every error text the procedure
	// states (empty: the texts are written as they are).
	ErrorPrefix string
	// PayloadError is the payload parse error text (bus trigger only; only
	// cause in scope); nil = the core's own text.
	PayloadError *celenv.Program
	Require      []*Check // nil when the field is absent
	Steps        []*Step
	// Publishes are the subjects of the publish_event steps of the procedure
	// (its if branches included; at most one), for the consumer order rule.
	Publishes []string
}

// Module is one module file.
type Module struct {
	File    string
	Name    string
	Checks  map[string]*NamedCheck
	Actions map[string]*Action
}

// NamedCheck is a check of a module, required as <module>.<name>.
type NamedCheck struct {
	Module string
	Name   string
	Params []string // declared parameters, in file order
	All    []*Check // inline entries only, evaluated in order with only params in scope
}

// Action is an action of a module, called by a call step.
type Action struct {
	Module string
	Name   string
	Params []string
	Steps  []*Step
}

// Check is one entry of a check list (require, the checks of assert, the all
// of a named check): either inline (That and Error) or named (Named and With).
type Check struct {
	That  *celenv.Program // inline: the condition (CEL bool)
	Error *celenv.Program // inline: the error text (CEL string, no cause)

	Named *NamedCheck // named: the check it requires
	With  []*Arg      // named: the arguments, in the order of Named.Params
}

// Arg is one parameter binding of with: the parameter and its expression in
// the caller's scope.
type Arg struct {
	Name string
	Expr *celenv.Program
}

// EmitGuard is the optional staged-outbox guard. All three expressions
// produce strings; store is fixed to data by the runner.
type EmitGuard struct {
	Key    *celenv.Program
	Member *celenv.Program
	Equals *celenv.Program
}

// EmitBound limits one map member of emitted object data and the whole value.
type EmitBound struct {
	Member        string
	ValueMaxBytes int64
	TotalMaxBytes int64
}

// Step is one validated step; only fields applicable to its type are set.
// See openspec/specs/procedure-runtime/spec.md, PRC-9.
type Step struct {
	Do      string
	Name    string          // output name; empty = no output kept
	When    *celenv.Program // nil = always
	ForEach *celenv.Program // nil = no loop

	// Names (plain strings, never evaluated).
	Store   string // store_get, store_put: StoreRecords or StoreData
	Mode    string // store_put
	Absent  string // store_get: AbsentNull (default) or AbsentError
	Subject string // publish_event, emit
	Project string // create_ticket
	Message string // log, stop

	// Expressions.
	Key         *celenv.Program // store_get, store_put, emit
	Value       *celenv.Program // compute, store_put, return
	Data        *celenv.Program // publish_event (exactly one of Data and Raw), emit
	MsgID       *celenv.Program // emit
	Raw         *celenv.Program // publish_event
	Summary     *celenv.Program // create_ticket
	Description *celenv.Program // create_ticket
	Issue       *celenv.Program // comment, get_ticket
	Text        *celenv.Program // comment
	Fields      *celenv.Program // log, stop
	That        *celenv.Program // if

	// Error-text expressions have cause in scope; nil selects cause after error_prefix.
	Error             *celenv.Program
	InProgress        *celenv.Program
	InProgressResolve *celenv.Program

	Checks []*Check // assert
	Guard  *EmitGuard
	Bound  *EmitBound
	Then   []*Step // if
	Else   []*Step // if; nil when absent
	Action *Action // call
	With   []*Arg  // call, in the order of Action.Params
}

// Procedure returns the loaded procedure of the name, or nil.
func (s *Set) Procedure(name string) *Procedure {
	for _, p := range s.Procedures {
		if p.Name == name {
			return p
		}
	}
	return nil
}

// HTTPProcedures returns the HTTP-triggered procedures, in file-name order.
func (s *Set) HTTPProcedures() []*Procedure {
	out := []*Procedure{}
	for _, p := range s.Procedures {
		if p.HTTPPath != "" {
			out = append(out, p)
		}
	}
	return out
}
