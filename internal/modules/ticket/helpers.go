// Package ticket holds the settings loader and the TKM-12 settings validator of
// the ticket process definition (procedures/processes/ticket.yaml). The process
// logic itself (poll result classification, synthetic resolution, issue marker,
// keys and issue texts) lives only in the shipped CEL definitions that the
// binary runs; the tests of this package drive those definitions on the real
// engine. External YouTrack work is deliberately absent: process transitions
// arm calls and the YouTrack effector owns every upstream interaction.
package ticket
