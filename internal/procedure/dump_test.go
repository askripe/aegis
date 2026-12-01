package procedure

import (
	"fmt"
	"sort"
	"strings"

	"github.com/askripe/aegis/internal/celenv"
)

// dumpSet renders a loaded set as text: each procedure with its trigger,
// fields, require and steps, each module with its checks and actions; every
// step with its type, name, when, for_each, names and the sources of its
// arguments, nested lists indented.
func dumpSet(s *Set) string {
	var b strings.Builder
	for _, p := range s.Procedures {
		fmt.Fprintf(&b, "procedure %s subject=%q http=%q use=%v error_prefix=%q payload_error=%s publishes=%v\n",
			p.Name, p.Subject, p.HTTPPath, p.Use, p.ErrorPrefix, src(p.PayloadError), p.Publishes)
		for _, c := range p.Require {
			dumpCheck(&b, "  require ", c)
		}
		dumpSteps(&b, "  ", p.Steps)
	}
	mods := make([]string, 0, len(s.Modules))
	for n := range s.Modules {
		mods = append(mods, n)
	}
	sort.Strings(mods)
	for _, n := range mods {
		m := s.Modules[n]
		fmt.Fprintf(&b, "module %s\n", m.Name)
		var cs, as []string
		for c := range m.Checks {
			cs = append(cs, c)
		}
		for a := range m.Actions {
			as = append(as, a)
		}
		sort.Strings(cs)
		sort.Strings(as)
		for _, c := range cs {
			nc := m.Checks[c]
			fmt.Fprintf(&b, "  check %s.%s params=%v\n", nc.Module, nc.Name, nc.Params)
			for _, e := range nc.All {
				dumpCheck(&b, "    all ", e)
			}
		}
		for _, a := range as {
			ac := m.Actions[a]
			fmt.Fprintf(&b, "  action %s.%s params=%v\n", ac.Module, ac.Name, ac.Params)
			dumpSteps(&b, "    ", ac.Steps)
		}
	}
	return b.String()
}

func src(p *celenv.Program) string {
	if p == nil {
		return "-"
	}
	return "⟪" + p.Source() + "⟫"
}

func dumpCheck(b *strings.Builder, ind string, c *Check) {
	if c.Named != nil {
		fmt.Fprintf(b, "%scheck %s.%s", ind, c.Named.Module, c.Named.Name)
		for _, a := range c.With {
			fmt.Fprintf(b, " %s=%s", a.Name, src(a.Expr))
		}
		b.WriteString("\n")
		return
	}
	fmt.Fprintf(b, "%sthat %s error %s\n", ind, src(c.That), src(c.Error))
}

func dumpSteps(b *strings.Builder, ind string, list []*Step) {
	for _, s := range list {
		fmt.Fprintf(b, "%s%s", ind, s.Do)
		for _, kv := range [][2]string{{"name", s.Name}, {"store", s.Store}, {"mode", s.Mode}, {"absent", s.Absent},
			{"subject", s.Subject}, {"project", s.Project}, {"message", s.Message}} {
			if kv[1] != "" {
				fmt.Fprintf(b, " %s=%s", kv[0], kv[1])
			}
		}
		if s.Action != nil {
			fmt.Fprintf(b, " action=%s.%s", s.Action.Module, s.Action.Name)
		}
		for _, kv := range []struct {
			k string
			p *celenv.Program
		}{{"when", s.When}, {"for_each", s.ForEach}, {"key", s.Key}, {"value", s.Value}, {"data", s.Data}, {"msg_id", s.MsgID},
			{"raw", s.Raw}, {"summary", s.Summary}, {"description", s.Description}, {"issue", s.Issue},
			{"text", s.Text}, {"fields", s.Fields}, {"that", s.That}, {"error", s.Error},
			{"in_progress", s.InProgress}, {"in_progress_resolve", s.InProgressResolve}} {
			if kv.p != nil {
				fmt.Fprintf(b, " %s=%s", kv.k, src(kv.p))
			}
		}
		if s.Guard != nil {
			fmt.Fprintf(b, " guard.key=%s guard.member=%s guard.equals=%s", src(s.Guard.Key), src(s.Guard.Member), src(s.Guard.Equals))
		}
		if s.Bound != nil {
			fmt.Fprintf(b, " bound={member:%s,value_max_bytes:%d,total_max_bytes:%d}", s.Bound.Member, s.Bound.ValueMaxBytes, s.Bound.TotalMaxBytes)
		}
		for _, a := range s.With {
			fmt.Fprintf(b, " with.%s=%s", a.Name, src(a.Expr))
		}
		b.WriteString("\n")
		for _, c := range s.Checks {
			dumpCheck(b, ind+"  ", c)
		}
		if s.Then != nil {
			fmt.Fprintf(b, "%s  then:\n", ind)
			dumpSteps(b, ind+"    ", s.Then)
		}
		if s.Else != nil {
			fmt.Fprintf(b, "%s  else:\n", ind)
			dumpSteps(b, ind+"    ", s.Else)
		}
	}
}

// nowGolden is the dump of the active files, with every declared step.
const nowGolden = `procedure closure subject="aegis.youtrack" http="" use=[links] error_prefix="closure" payload_error=⟪"payload is not a JSON object"⟫ publishes=[aegis.ticket.closed]
  require that ⟪type(input.data) == map⟫ error ⟪"payload is not a JSON object"⟫
  stop message=closure skipped when=⟪!(has(input.data.resolved) && type(input.data.resolved) == bool && input.data.resolved)⟫ fields=⟪{"state": "not resolved"}⟫
  assert
    that ⟪has(input.data.issue) && type(input.data.issue) == string⟫ error ⟪"payload issue is not a string"⟫
  store_get name=index_raw store=data absent=null key=⟪"ticket." + input.data.issue⟫ error=⟪"read the index: " + cause⟫ in_progress=⟪"in progress before the index read: " + cause⟫
  stop message=closure skipped when=⟪index_raw == null⟫ fields=⟪{"state": "no index"}⟫
  compute name=ticket_index value=⟪json_decode(index_raw)⟫ error=⟪"index value is not a JSON object"⟫
  assert
    that ⟪type(ticket_index) == map⟫ error ⟪"index value is not a JSON object"⟫
    that ⟪has(ticket_index.link) && type(ticket_index.link) == string⟫ error ⟪"index value has no string link"⟫
  store_get name=link_raw store=data absent=null key=⟪ticket_index.link⟫ error=⟪"read the link: " + cause⟫ in_progress=⟪"in progress before the link read: " + cause⟫
  stop message=closure skipped when=⟪link_raw == null⟫ fields=⟪{"state": "no link"}⟫
  compute name=link value=⟪json_decode(link_raw)⟫ error=⟪"link value is not a JSON object"⟫
  assert
    that ⟪type(link) == map⟫ error ⟪"link value is not a JSON object"⟫
    that ⟪has(link.state) && type(link.state) == string⟫ error ⟪"link value has no string state"⟫
  stop message=closure skipped when=⟪link.state != "open"⟫ fields=⟪{"state": link.state}⟫
  assert
    check links.open_episode link=⟪link⟫
    check links.open_ticket link=⟪link⟫
  compute name=tid value=⟪has(link.ticket) ? link.ticket : ""⟫
  stop message=closure skipped when=⟪tid == ""⟫ fields=⟪{"state": "no ticket"}⟫
  stop message=closure skipped when=⟪tid != input.data.issue⟫ fields=⟪{"state": "other ticket"}⟫
  emit subject=aegis.ticket.closed key=⟪"ticket_closed." + tid + "." + link.episode⟫ data=⟪{"schema_version": 1, "ticket": tid, "link": ticket_index.link, "episode": link.episode}⟫ msg_id=⟪"ticket-closed:" + tid + ":" + link.episode⟫ error=⟪"write the ticket-closed outbox entry: " + cause⟫ in_progress=⟪"in progress before the ticket-closed outbox write: " + cause⟫ guard.key=⟪ticket_index.link⟫ guard.member=⟪"state"⟫ guard.equals=⟪"closed"⟫
  store_put store=data mode=overwrite key=⟪ticket_index.link⟫ value=⟪{"state": "closed", "ticket": tid, "episode": link.episode}⟫ error=⟪"put the closed link: " + cause⟫ in_progress=⟪"in progress before the link write: " + cause⟫
  log message=link closed fields=⟪{"issue": input.data.issue, "link": ticket_index.link, "episode": link.episode, "ticket": tid}⟫
procedure linking subject="aegis.alert" http="" use=[records links] error_prefix="linker" payload_error=⟪"payload: " + cause⟫ publishes=[aegis.link]
  require check records.payload_object data=⟪input.data⟫
  require check records.payload_record data=⟪input.data⟫
  require check records.payload_has_alert data=⟪input.data⟫
  require that ⟪size(input.data) == 2⟫ error ⟪"payload is not a MOD-15 object"⟫
  require check records.alert_index alert=⟪input.data.alert⟫ text=⟪json_member_text(input.raw, "alert")⟫
  call name=rec action=records.read with.record=⟪input.data.record⟫ with.alert=⟪input.data.alert⟫
  assert
    that ⟪rec.alert == null || type(rec.alert) == map⟫ error ⟪"alert " + string(input.data.alert) + " is not an object"⟫
    check records.alert_labels alert=⟪rec.alert⟫ what=⟪"alert " + string(input.data.alert)⟫
  compute name=ident value=⟪sha256(rec.alert.labels.alertname)⟫
  compute name=key value=⟪"link." + ident⟫
  store_get name=link_raw store=data absent=null key=⟪key⟫ error=⟪"read " + key + ": " + cause⟫ in_progress=⟪"in progress before the link read: " + cause⟫
  call name=link action=links.decode when=⟪link_raw != null⟫ with.raw=⟪link_raw⟫
  assert when=⟪link != null && link.state == "open"⟫
    check links.open_episode link=⟪link⟫
  stop message=alert not linked when=⟪(link != null && link.state != "open" && link.state != "closed") || (rec.alert.status != "firing" && (link == null || link.state != "open"))⟫ fields=⟪{"link": key, "state": link == null ? "absent" : link.state}⟫
  compute name=opens value=⟪link == null || link.state == "closed"⟫
  compute name=episode value=⟪opens ? input.id : link.episode⟫
  if that=⟪link == null⟫
    then:
      store_put store=data mode=create key=⟪key⟫ value=⟪{"state": "open", "episode": episode}⟫ error=⟪"create " + key + ": " + cause⟫ in_progress=⟪"in progress before the link write: " + cause⟫
    else:
      store_put store=data mode=overwrite when=⟪opens⟫ key=⟪key⟫ value=⟪{"state": "open", "episode": episode}⟫ error=⟪"put " + key + ": " + cause⟫ in_progress=⟪"in progress before the link write: " + cause⟫
  compute name=member value=⟪"member." + ident + "." + episode + "." + input.data.record + "." + string(input.data.alert)⟫
  store_put store=data mode=create_or_keep key=⟪member⟫ value=⟪{"link": key, "episode": episode, "record": input.data.record, "alert": input.data.alert}⟫ error=⟪"create " + member + ": " + cause⟫ in_progress=⟪"in progress before the member write: " + cause⟫
  publish_event subject=aegis.link data=⟪{"link": key, "record": input.data.record, "alert": input.data.alert}⟫ error=⟪"publish on aegis.link: " + cause⟫ in_progress=⟪"in progress before the publish: " + cause⟫
  log message=alert linked fields=⟪{"link": key, "episode": episode, "opened": opens}⟫
procedure ticket subject="aegis.link" http="" use=[records links] error_prefix="ticket" payload_error=⟪"payload: " + cause⟫ publishes=[aegis.ticket aegis.youtrack aegis.ticket.repeat]
  require check records.payload_object data=⟪input.data⟫
  require that ⟪input.data != null && has(input.data.link) && type(input.data.link) == string⟫ error ⟪"payload link is not a string"⟫
  require check records.payload_record data=⟪input.data⟫
  require check records.payload_has_alert data=⟪input.data⟫
  require that ⟪size(input.data) == 3⟫ error ⟪"payload is not an LNK-9 object"⟫
  require check records.alert_index alert=⟪input.data.alert⟫ text=⟪json_member_text(input.raw, "alert")⟫
  store_get name=link_raw store=data absent=null key=⟪input.data.link⟫ error=⟪"read " + input.data.link + ": " + cause⟫ in_progress=⟪"in progress before the link read: " + cause⟫
  call name=rec action=records.read with.record=⟪input.data.record⟫ with.alert=⟪input.data.alert⟫
  assert
    that ⟪rec.alert != null && type(rec.alert) == map⟫ error ⟪"alert " + string(input.data.alert) + " is not an object"⟫
    that ⟪link_raw != null⟫ error ⟪"link " + input.data.link + " not found"⟫
  call name=link action=links.decode with.raw=⟪link_raw⟫
  stop message=ticket skipped when=⟪link.state != "open"⟫ fields=⟪{"link": input.data.link, "state": link.state}⟫
  assert
    check links.open_episode link=⟪link⟫
    check links.open_ticket link=⟪link⟫
  compute name=ticket_id value=⟪has(link.ticket) ? link.ticket : ""⟫
  if that=⟪ticket_id == ""⟫
    then:
      assert
        check records.alert_labels alert=⟪rec.alert⟫ what=⟪"alert"⟫
        check records.alert_starts_at alert=⟪rec.alert⟫
        that ⟪has(rec.body.externalURL) && type(rec.body.externalURL) == string⟫ error ⟪"record body has no string externalURL"⟫
      compute name=ep8 value=⟪size(bytes(link.episode)) < 8 ? "00000000".substring(size(bytes(link.episode))) + link.episode : link.episode⟫
      create_ticket name=new_ticket project=OPS summary=⟪"test AEGIS-" + ep8 + " " + rec.alert.labels.alertname⟫ description=⟪rec.body.externalURL + "\n\n" + rec.alert.status + "  " + rec.alert.labels.alertname + "  since " + rec.alert.startsAt⟫ in_progress=⟪"in progress before the create: " + cause⟫ in_progress_resolve=⟪"in progress before the resolve: " + cause⟫
      log message=ticket created fields=⟪{"link": input.data.link, "episode": link.episode, "ticket": new_ticket}⟫
      store_put store=data mode=create_or_keep key=⟪"ticket." + new_ticket⟫ value=⟪{"link": input.data.link}⟫ error=⟪"create ticket." + new_ticket + ": " + cause⟫ in_progress=⟪"in progress before the index write: " + cause⟫
      emit subject=aegis.ticket key=⟪"ticket_created." + new_ticket⟫ data=⟪{"schema_version": 1, "ticket": new_ticket, "link": input.data.link, "episode": link.episode, "record": input.data.record, "alert": input.data.alert, "alertname": rec.alert.labels.alertname, "labels": rec.alert.labels, "starts_at": rec.alert.startsAt, "runbook_url": has(rec.alert.annotations) && has(rec.alert.annotations.runbook_url) && type(rec.alert.annotations.runbook_url) == string && size(bytes(rec.alert.annotations.runbook_url)) < 2049 ? rec.alert.annotations.runbook_url : ""}⟫ msg_id=⟪"ticket-created:" + new_ticket⟫ error=⟪"write the ticket-created outbox entry: " + cause⟫ in_progress=⟪"in progress before the ticket-created outbox write: " + cause⟫ guard.key=⟪input.data.link⟫ guard.member=⟪"ticket"⟫ guard.equals=⟪new_ticket⟫ bound={member:labels,value_max_bytes:1024,total_max_bytes:16384}
      store_put store=data mode=overwrite key=⟪input.data.link⟫ value=⟪{"state": "open", "ticket": new_ticket, "episode": link.episode}⟫ error=⟪"put " + input.data.link + ": " + cause⟫ in_progress=⟪"in progress before the link write: " + cause⟫
    else:
      get_ticket name=poll issue=⟪ticket_id⟫ in_progress=⟪"in progress before the poll: " + cause⟫
      if that=⟪poll.resolved⟫
        then:
          publish_event subject=aegis.youtrack data=⟪{"issue": ticket_id, "resolved": true}⟫ error=⟪"publish the closure event: " + cause⟫ in_progress=⟪"in progress before the publish: " + cause⟫
          log message=closure published fields=⟪{"link": input.data.link, "episode": link.episode, "ticket": ticket_id}⟫
        else:
          assert
            check records.alert_labels alert=⟪rec.alert⟫ what=⟪"alert"⟫
            check records.alert_starts_at alert=⟪rec.alert⟫
          comment issue=⟪ticket_id⟫ text=⟪"Alertmanager: " + rec.alert.status + "  " + rec.alert.labels.alertname + "  since " + rec.alert.startsAt⟫ in_progress=⟪"in progress before the comment: " + cause⟫
          emit subject=aegis.ticket.repeat key=⟪"ticket_repeat." + ticket_id + "." + input.id⟫ data=⟪{"schema_version": 1, "ticket": ticket_id, "link": input.data.link, "episode": link.episode, "record": input.data.record, "alert": input.data.alert, "alertname": rec.alert.labels.alertname, "labels": rec.alert.labels, "starts_at": rec.alert.startsAt, "runbook_url": has(rec.alert.annotations) && has(rec.alert.annotations.runbook_url) && type(rec.alert.annotations.runbook_url) == string && size(bytes(rec.alert.annotations.runbook_url)) < 2049 ? rec.alert.annotations.runbook_url : "", "status": rec.alert.status}⟫ msg_id=⟪"ticket-repeat:" + ticket_id + ":" + input.id⟫ error=⟪"write the ticket-repeat outbox entry: " + cause⟫ in_progress=⟪"in progress before the ticket-repeat outbox write: " + cause⟫ bound={member:labels,value_max_bytes:1024,total_max_bytes:16384}
          log message=comment added fields=⟪{"link": input.data.link, "episode": link.episode, "ticket": ticket_id}⟫
procedure youtrack subject="" http="/v1/youtrack" use=[] error_prefix="" payload_error=- publishes=[aegis.youtrack]
  publish_event name=event subject=aegis.youtrack raw=⟪input.raw⟫ error=⟪"publish: " + cause⟫
  log message=youtrack webhook published fields=⟪{"status": 200, "event": event}⟫
module links
  check links.open_episode params=[link]
    all that ⟪has(params.link.episode) && type(params.link.episode) == string⟫ error ⟪"open link has no string episode"⟫
  check links.open_ticket params=[link]
    all that ⟪!has(params.link.ticket) || type(params.link.ticket) == string⟫ error ⟪"open link has a ticket that is not a string"⟫
  action links.decode params=[raw]
    compute name=link value=⟪json_decode(params.raw)⟫ error=⟪"link value: " + cause⟫
    assert
      that ⟪link == null || type(link) == map⟫ error ⟪"link value: json: cannot unmarshal " + json_kind(link) + " into Go value of type map[string]json.RawMessage"⟫
      that ⟪link != null && has(link.state) && type(link.state) == string⟫ error ⟪"link value has no string state"⟫
    return value=⟪link⟫
module records
  check records.alert_index params=[alert text]
    all that ⟪params.alert == null || json_kind(params.alert) == "number"⟫ error ⟪"payload alert is not a number"⟫
    all that ⟪type(params.alert) == int⟫ error ⟪"payload alert " + (params.alert == null ? "" : params.text) + " is not an integer"⟫
    all that ⟪params.alert >= 0⟫ error ⟪"payload alert " + string(params.alert) + " is negative"⟫
  check records.alert_labels params=[alert what]
    all that ⟪params.alert != null && has(params.alert.status) && type(params.alert.status) == string⟫ error ⟪params.what + " has no string status"⟫
    all that ⟪has(params.alert.labels)⟫ error ⟪params.what + " has no labels"⟫
    all that ⟪params.alert.labels == null || type(params.alert.labels) == map⟫ error ⟪params.what + " labels is not an object"⟫
    all that ⟪params.alert.labels != null && has(params.alert.labels.alertname) && type(params.alert.labels.alertname) == string⟫ error ⟪params.what + " has no string alertname"⟫
  check records.alert_starts_at params=[alert]
    all that ⟪has(params.alert.startsAt) && type(params.alert.startsAt) == string⟫ error ⟪"alert has no string startsAt"⟫
  check records.payload_has_alert params=[data]
    all that ⟪has(params.data.alert)⟫ error ⟪"payload has no alert"⟫
  check records.payload_object params=[data]
    all that ⟪params.data == null || type(params.data) == map⟫ error ⟪"payload: json: cannot unmarshal " + json_kind(params.data) + " into Go value of type map[string]json.RawMessage"⟫
  check records.payload_record params=[data]
    all that ⟪params.data != null && has(params.data.record) && type(params.data.record) == string⟫ error ⟪"payload record is not a string"⟫
  action records.read params=[record alert]
    store_get name=raw store=records absent=error key=⟪params.record⟫ error=⟪"read " + params.record + ": " + cause⟫ in_progress=⟪"in progress before the record read: " + cause⟫
    compute name=rec value=⟪json_decode(raw)⟫ error=⟪"record value: " + cause⟫
    assert
      that ⟪rec == null || type(rec) == map⟫ error ⟪"record value: json: cannot unmarshal " + json_kind(rec) + " into Go value of type map[string]json.RawMessage"⟫
      that ⟪rec != null && has(rec.body)⟫ error ⟪"record value has no body"⟫
      that ⟪rec.body == null || type(rec.body) == map⟫ error ⟪"record body is not an object"⟫
      that ⟪rec.body != null && has(rec.body.alerts)⟫ error ⟪"record body has no alerts"⟫
      that ⟪rec.body.alerts == null || json_kind(rec.body.alerts) == "array"⟫ error ⟪"record alerts is not an array"⟫
      that ⟪rec.body.alerts != null && params.alert < size(rec.body.alerts)⟫ error ⟪"record has no alert " + string(params.alert)⟫
    return value=⟪{"body": rec.body, "alert": rec.body.alerts[params.alert]}⟫
`
