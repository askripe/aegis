package effector

import "sort"

// processorErrorDescriptors are the final failures the common processor can
// publish independently of an operation adapter. Infrastructure failures that
// only negatively acknowledge a delivery are deliberately absent.
var processorErrorDescriptors = []ErrorDescriptor{
	{Class: ClassInvalid, Code: CodeArgsSchema},
	{Class: ClassInvalid, Code: CodeDepthExceeded},
	{Class: ClassInvalid, Code: CodeInvalidEnvelope},
	{Class: ClassInvalid, Code: CodeUnknownOperation},
	{Class: ClassTimeout, Code: CodeTimeout},
	{Class: ClassExpired, Code: CodeExpired},
	{Class: ClassExpired, Code: CodeCancelled},
	{Class: ClassExhausted, Code: CodeDeliveryExhausted},
	{Class: ClassLimit, Code: CodeTooLarge},
	{Class: ClassPermanent, Code: CodeOperationFailed},
}

// ProcessorErrorDescriptors returns the processor-owned part of an operation's
// error manifest. class is the class seen by the common processor, which can
// differ from an adapter's published class when it uses the read-style path.
func ProcessorErrorDescriptors(class OperationClass) []ErrorDescriptor {
	descriptors := append([]ErrorDescriptor(nil), processorErrorDescriptors...)
	if class != Read {
		descriptors = append(descriptors, ErrorDescriptor{Class: ClassPermanent, Code: CodeWriteNotConfirmed})
	}
	return descriptors
}

// ManifestErrors combines actual adapter failures with the processor failures
// for class, removes duplicates, and sorts the result for stable wire output.
func ManifestErrors(class OperationClass, adapterErrors ...ErrorDescriptor) []ErrorDescriptor {
	descriptors := append(ProcessorErrorDescriptors(class), adapterErrors...)
	sort.Slice(descriptors, func(i, j int) bool {
		if descriptors[i].Class != descriptors[j].Class {
			return descriptors[i].Class < descriptors[j].Class
		}
		return descriptors[i].Code < descriptors[j].Code
	})
	out := descriptors[:0]
	for _, descriptor := range descriptors {
		if len(out) != 0 && out[len(out)-1] == descriptor {
			continue
		}
		out = append(out, descriptor)
	}
	return out
}
