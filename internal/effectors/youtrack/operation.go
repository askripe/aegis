package youtrack

import (
	"context"
	"encoding/json"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/effectors/primitive"
)

type operation struct {
	effector *Effector
	name     string
	class    effector.OperationClass
}

func commandArgs(args any) ([]byte, *effector.Error) {
	encoded, err := json.Marshal(args)
	if err != nil {
		return nil, failure(effector.ClassInvalid, primitive.CodeBadArgs)
	}
	return encoded, nil
}

func (o *operation) commentOperation(cmd effector.Command, identity effector.Identity) (*primitive.CommentOperation, *effector.Error) {
	encoded, argsFailure := commandArgs(cmd.Args)
	if argsFailure != nil {
		return nil, argsFailure
	}
	args, decodeFailure := primitive.DecodeCommentArgs(encoded)
	if decodeFailure != nil {
		return nil, convertError(decodeFailure)
	}
	if args.Issue == "" {
		args.Issue = identity.Issue
	}
	if args.Marker == "" {
		args.Marker = identity.Marker
		// An EFC-19 recheck rebuilds the command from sent.<cmd_id>, whose
		// identity keeps the marker but not marker_kind. The marker grammar
		// tells the kinds apart (v1: Enrichment, v2:<family>: Comment), so the
		// stored v2 marker is looked up as the Comment line it was written as.
		if args.MarkerKind == "" && primitive.ValidateMarker("Comment", args.Marker) {
			args.MarkerKind = "Comment"
		}
	}
	return &primitive.CommentOperation{API: o.effector.legacy, Args: args, CommentCaps: o.effector.cfg.CommentCaps}, nil
}

func (o *operation) attachOperation(cmd effector.Command, identity effector.Identity) (*primitive.AttachOperation, *effector.Error) {
	encoded, argsFailure := commandArgs(cmd.Args)
	if argsFailure != nil {
		return nil, argsFailure
	}
	args, decodeFailure := primitive.DecodeAttachArgs(encoded)
	if decodeFailure != nil {
		return nil, convertError(decodeFailure)
	}
	if args.Issue == "" {
		args.Issue = identity.Issue
	}
	if args.Name == "" {
		args.Name = identity.Name
	}
	return &primitive.AttachOperation{API: o.effector.legacy, Blobs: o.effector.cfg.Blobs, Args: args}, nil
}

func (o *operation) Identify(cmd effector.Command) (effector.Identity, *effector.Error) {
	identity := effector.Identity{}
	if forced, ok := o.effector.forced.LoadAndDelete(cmd.CmdID); ok {
		return identity, forced.(*effector.Error)
	}
	identity.Issue, _ = cmd.Args["issue"].(string)
	identity.Project, _ = cmd.Args["project"].(string)
	identity.Name, _ = cmd.Args["name"].(string)
	identity.Marker, _ = cmd.Args["marker"].(string)
	switch o.name {
	case "create_issue":
		args, parseFailure := parseCreateArgs(cmd.Args)
		if parseFailure != nil {
			return identity, parseFailure
		}
		if validateFailure := o.effector.validateCreate(args); validateFailure != nil {
			return identity, validateFailure
		}
		identity.Project, identity.Marker = args.Project, args.Marker
	case "comment":
		comment, commentFailure := o.commentOperation(cmd, identity)
		if commentFailure != nil {
			return identity, commentFailure
		}
		if validateFailure := comment.Validate(); validateFailure != nil {
			return identity, convertError(validateFailure)
		}
	case "attach":
		attach, attachFailure := o.attachOperation(cmd, identity)
		if attachFailure != nil {
			return identity, attachFailure
		}
		if validateFailure := attach.Validate(); validateFailure != nil {
			return identity, convertError(validateFailure)
		}
	case "update_fields":
		fields, ok := fieldArgs(cmd.Args)
		if !ok {
			return identity, failure(effector.ClassInvalid, primitive.CodeBadArgs)
		}
		if fieldFailure := o.effector.validateFields(fields); fieldFailure != nil {
			return identity, fieldFailure
		}
	case "set_state":
		state, _ := cmd.Args["state"].(string)
		if !contains(o.effector.cfg.AllowedStates, state) {
			return identity, failure(effector.ClassInvalid, primitive.CodeBadState)
		}
	case "link_issues":
		name, _ := cmd.Args["link_type"].(string)
		if !contains(o.effector.cfg.AllowedLinkTypes, name) {
			return identity, failure(effector.ClassInvalid, primitive.CodeBadLinkType)
		}
	}
	return identity, nil
}

func (o *operation) externalError(ctx context.Context, failure *primitive.Error) *effector.Error {
	o.effector.pausePrimitive(ctx, WriteRateKey, failure)
	return convertError(failure)
}

func (o *operation) Execute(ctx context.Context, request effector.Request) effector.AttemptResult {
	output, executeFailure := o.execute(ctx, request)
	return effector.AttemptResult{Output: output, Failure: withIssue(executeFailure, request.Command)}
}

// AdmitRepeat takes create's second token after its reliable miss and before
// the common processor advances sent. Other repeats reserved both tokens on
// delivery admission and need no additional grant here.
func (o *operation) AdmitRepeat(ctx context.Context, request effector.Request) *effector.Error {
	if o.name != "create_issue" || !request.Repeat {
		return nil
	}
	return o.effector.takeWriteToken(ctx)
}

// withIssue names the validated issue key of the command on an upstream
// failure, so the processor's PRIM-18 failure record can name route template,
// issue and code. Only a key matching the issue pattern is ever copied.
func withIssue(failure *effector.Error, cmd effector.Command) *effector.Error {
	if failure == nil || failure.Route == "" {
		return failure
	}
	if issue, _ := cmd.Args["issue"].(string); primitive.ValidIssue(issue) {
		failure.Issue = issue
	}
	return failure
}

// preSendFailure converts a failure of the pre-send list of comment or attach.
// A truncated list there is the PRIM-15/PRIM-16 precondition decided before
// any write request, so it is marked NotSent and finishes without the grace.
func (o *operation) preSendFailure(ctx context.Context, failure *primitive.Error) *effector.Error {
	converted := o.externalError(ctx, failure)
	if converted != nil && converted.Class == effector.ClassPrecondition && converted.Code == primitive.CodeListTruncated {
		converted.NotSent = true
	}
	return converted
}

func (o *operation) execute(ctx context.Context, request effector.Request) (map[string]any, *effector.Error) {
	cmd := request.Command
	rateKey := ReadRateKey
	if o.class != effector.Read {
		rateKey = WriteRateKey
	}
	ctx = context.WithValue(ctx, rateKeyContext{}, rateKey)
	switch o.name {
	case "list_attachments":
		return o.effector.listAttachments(ctx, cmd.Args)
	case "list_comments":
		return o.effector.listComments(ctx, cmd.Args)
	case "count_comments":
		return o.effector.countComments(ctx, cmd.Args)
	case "get_issue":
		return o.effector.getIssue(ctx, cmd.Args)
	case "search_issues":
		return o.effector.searchIssues(ctx, cmd.Args)
	case "comment":
		comment, commentFailure := o.commentOperation(cmd, request.Identity)
		if commentFailure != nil {
			return nil, commentFailure
		}
		if validateFailure := comment.Validate(); validateFailure != nil {
			return nil, convertError(validateFailure)
		}
		if request.Repeat {
			output, sendFailure := comment.Send(ctx)
			return output, o.externalError(ctx, sendFailure)
		}
		output, found, reconcileFailure := comment.Reconcile(ctx)
		if reconcileFailure != nil {
			return nil, o.preSendFailure(ctx, reconcileFailure)
		}
		if found {
			return output, nil
		}
		output, sendFailure := comment.Send(ctx)
		return output, o.externalError(ctx, sendFailure)
	case "attach":
		attach, attachFailure := o.attachOperation(cmd, request.Identity)
		if attachFailure != nil {
			return nil, attachFailure
		}
		if validateFailure := attach.Validate(); validateFailure != nil {
			return nil, convertError(validateFailure)
		}
		if request.Repeat {
			data, verifyFailure := primitive.VerifyPNGReference(ctx, o.effector.cfg.Blobs, attach.Args.Blob)
			if verifyFailure != nil {
				return nil, convertError(verifyFailure)
			}
			item, sendFailure := o.effector.legacy.UploadAttachment(ctx, attach.Args.Issue, attach.Args.Name, data)
			if sendFailure != nil {
				return nil, o.externalError(ctx, sendFailure)
			}
			return map[string]any{"attachment_id": item.ID, "name": item.Name, "size": len(data), "reused": false}, nil
		}
		output, found, reconcileFailure := attach.Reconcile(ctx)
		if reconcileFailure != nil {
			return nil, o.preSendFailure(ctx, reconcileFailure)
		}
		if found {
			return output, nil
		}
		output, sendFailure := attach.Send(ctx)
		return output, o.externalError(ctx, sendFailure)
	case "create_issue":
		args, parseFailure := parseCreateArgs(cmd.Args)
		if parseFailure != nil {
			return nil, parseFailure
		}
		if validateFailure := o.effector.validateCreate(args); validateFailure != nil {
			return nil, validateFailure
		}
		if gateFailure := o.effector.checkCreateGate(ctx, args.Project); gateFailure != nil {
			return nil, gateFailure
		}
		return o.effector.createIssue(ctx, request, args)
	case "update_fields":
		return o.effector.updateFields(ctx, cmd)
	case "set_state":
		return o.effector.setState(ctx, cmd)
	case "link_issues":
		return o.effector.linkIssues(ctx, cmd)
	case "delete_comments":
		return o.effector.deleteComments(ctx, cmd)
	case "append_comment":
		return o.effector.appendComment(ctx, cmd)
	default:
		return nil, failure(effector.ClassInvalid, effector.CodeUnknownOperation)
	}
}

func (o *operation) Reconcile(ctx context.Context, request effector.Request) effector.ReconcileResult {
	result := o.reconcile(ctx, request)
	result.Failure = withIssue(result.Failure, request.Command)
	return result
}

func (o *operation) reconcile(ctx context.Context, request effector.Request) effector.ReconcileResult {
	ctx = context.WithValue(ctx, rateKeyContext{}, WriteRateKey)
	switch o.name {
	case "create_issue":
		return o.effector.reconcileCreate(ctx, request)
	case "comment", "attach":
		var write primitive.WriteOperation
		if o.name == "comment" {
			comment, commentFailure := o.commentOperation(request.Command, request.Identity)
			if commentFailure != nil {
				return effector.ReconcileResult{Failure: commentFailure}
			}
			write = comment
		} else {
			attach, attachFailure := o.attachOperation(request.Command, request.Identity)
			if attachFailure != nil {
				return effector.ReconcileResult{Failure: attachFailure}
			}
			write = attach
		}
		output, found, reconcileFailure := write.Reconcile(ctx)
		if reconcileFailure != nil {
			converted := o.externalError(ctx, reconcileFailure)
			if converted.Class == effector.ClassPrecondition && converted.Code == primitive.CodeListTruncated {
				// PRIM-17: a truncated reconciliation read is not a miss; the
				// delivery negatively acknowledges and lists again later.
				converted = failure(effector.ClassTransient, primitive.CodeListTruncated)
			}
			return effector.ReconcileResult{Failure: converted}
		}
		if found {
			return effector.ReconcileResult{Found: true, Output: output}
		}
		return effector.ReconcileResult{ReliableMiss: true}
	default:
		output, executeFailure := o.execute(ctx, request)
		if executeFailure != nil {
			return effector.ReconcileResult{Failure: executeFailure}
		}
		return effector.ReconcileResult{Found: true, Output: output}
	}
}
