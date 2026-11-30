#!/usr/bin/env python3
"""Authoring helper for the verbose, closed-surface enrichment CEL."""
from pathlib import Path
import json
import textwrap

ROOT = Path(__file__).resolve().parents[3]


def q(value):
    return json.dumps(value)


def bind(name, value, body):
    return f"[{value}].map({name}, {body})[0]"


def binds(pairs, body):
    for name, value in reversed(pairs):
        body = bind(name, value, body)
    return body


def obj(fields):
    return "{" + ",".join(f"{q(k)}:{v}" for k, v in fields.items()) + "}"


def d(name, default):
    defaults = {
        "instance": 'hex16("enr:v1:" + event.id)',
        "profile": '""', "settings_revision": '""',
        "slices": "0", "last_anchor_ms": "0", "suppressed": "0",
        "suppressed_total": "0", "cap_posted": "false", "status": '"open"',
        "plans": "{}", "legacy": "false", "renders": "0", "pending": "{}",
        "decision": "{}",
    }
    return f"(has(data.{name})?data.{name}:{defaults.get(name, default)})"


def decision(seq, dec, reason, outcome):
    return obj({"seq": seq, "decision": dec, "reason": reason, "outcome": outcome})


def data_expr(seq, dec, reason, outcome, **overrides):
    names = ["instance", "profile", "settings_revision", "slices",
             "last_anchor_ms", "suppressed", "suppressed_total", "cap_posted", "status",
             "plans", "legacy", "renders", "pending"]
    fields = {name: overrides.get(name, d(name, None)) for name in names}
    fields["decision"] = decision(seq, dec, reason, outcome)
    return obj(fields)


def transition(data, state=None, note='"done"', calls=None, cancel=None, result=None):
    fields = {"state": state or "state", "data": data, "note": note}
    if calls is not None:
        fields["calls"] = calls
    if cancel is not None:
        fields["cancel"] = cancel
    if result is not None:
        fields["result"] = result
    return obj(fields)


def skip(seq, reason, suppressed=False, dec='"skipped"'):
    overrides = {}
    if suppressed:
        overrides["suppressed"] = f'{d("suppressed", None)}+1'
        overrides["suppressed_total"] = f'{d("suppressed_total", None)}+1'
    data = data_expr(seq, dec, reason, '""', **overrides)
    note = reason if reason != '""' else dec
    return transition(data, note=note)


def milliseconds(duration):
    return f"epoch_ms(ts_ms(0)+{duration})"


def text_cap(count):
    # Each item remains below 4 KiB and all item texts stay below 48 KiB.
    return f"(({count})>12?int(49152/({count})):4096)"


def effective_limit(p, name):
    family = f"settings.families[{p}.extends]"
    return (f"(has({p}.limits)&&has({p}.limits.{name})?{p}.limits.{name}:"
            f"has({family}.limits)&&has({family}.limits.{name})?{family}.limits.{name}:"
            f"settings.defaults.limits.{name})")


def effective_repeat(p, name):
    family = f"settings.families[{p}.extends]"
    return (f"(has({p}.repeat)&&has({p}.repeat.{name})?{p}.repeat.{name}:"
            f"has({family}.repeat)&&has({family}.repeat.{name})?{family}.repeat.{name}:"
            f"settings.defaults.repeat.{name})")


def source_normal():
    return obj({
        "ticket": "event.data.ticket", "link": "event.data.link", "episode": "event.data.episode",
        "alertname": "event.data.alertname", "labels": "event.data.labels",
        "runbook_url": "event.data.runbook_url",
        "starts_ms": "epoch_ms(timestamp(event.data.starts_at))",
        "anchor_ms": "epoch_ms(timestamp(event.data.created_at))",
    })


def source_refresh():
    latest = 'data.plans.map(k,k).filter(k,data.plans.all(j,data.plans[j].anchor_ms<=data.plans[k].anchor_ms))[0]'
    fields = {k: f"data.plans[{latest}].source.{k}" for k in
              ["ticket", "link", "episode", "alertname", "labels", "runbook_url", "starts_ms"]}
    fields["anchor_ms"] = "epoch_ms(event.at)"
    return obj(fields)


def narrow_source(p, source, full_items, repeat_items):
    """Keep only labels that this profile can use now or on a later refresh."""
    family = f"settings.families[{p}.extends]"
    all_items = f"({full_items}+{repeat_items})"
    variable_use = (f'(has({p}.vars)&&{p}.vars.exists(v,{p}.vars[v]=="label:"+k))||'
                    f'(has({family}.vars)&&{family}.vars.exists(v,(!has({p}.vars)||!(v in {p}.vars))&&'
                    f'{family}.vars[v]=="label:"+k))')
    item_use = (f'{all_items}.exists(i,has(i.query)&&k in i.query.matchers||has(i.active_alerts)&&'
                f'(has(i.active_alerts.filter_labels)?k in i.active_alerts.filter_labels:'
                f'k in ["kubernetes_cluster_name","team","category"]))')
    label_keys = (f'{source}.labels.map(k,k).filter(k,k=="kubernetes_cluster_name"||k=="namespace"||'
                  f'({variable_use})||({item_use}))')
    labels = map_from_pairs(f'{label_keys}.map(k,json_encode(k)+":"+json_encode({source}.labels[k]))')
    fields = {k: f"{source}.{k}" for k in
              ["ticket", "link", "episode", "alertname", "runbook_url", "starts_ms", "anchor_ms"]}
    fields["labels"] = labels
    return obj(fields)


def plan_with_outcome(plan, outcome):
    return obj({k: f"{plan}.{k}" for k in
                ["variant", "items", "from_ms", "to_ms", "anchor_ms", "suppressed_before",
                 "settings_revision", "source", "header", "limits", "omitted", "dashboard"]} | {"outcome": outcome})


def set_outcome(plans, seq, outcome):
    entries = (f'{plans}.map(k,json_encode(k)+":"+json_encode(k=={seq}?'
               f'{plan_with_outcome(f"{plans}[k]", outcome)}:{plans}[k])).join(",")')
    return f'json_decode(bytes("{{"+{entries}+"}}"))'


def pending_put(pending, item_id, entry):
    entries = (f'{pending}.map(k,json_encode(k)+":"+json_encode({pending}[k])).join(",")')
    comma = f'(size({pending})>0?",":"")'
    return (f'json_decode(bytes("{{"+{entries}+{comma}+json_encode({item_id})+":"+'
            f'json_encode({entry})+"}}"))')


def map_from_pairs(pairs):
    return f'json_decode(bytes("{{"+{pairs}.join(",")+"}}"))'


def dashboard_link(dashboard, vars_expr, from_ms, to_ms):
    query = (f'{vars_expr}.map(k,"&var-"+url_query(k)+"="+url_query(string({vars_expr}[k]))).join("")')
    return (f'settings.links.grafana_base+"/d/"+{dashboard}+"?from="+string({from_ms})+'
            f'"&to="+string({to_ms})+{query}')


def explore_link(query, datasource, from_ms, to_ms):
    state = obj({"range": obj({"from": from_ms, "to": to_ms}),
                 "datasource": datasource, "template_id": query})
    return f'settings.links.grafana_base+"/explore?left="+url_query(json_encode({state}))'


def var_entries(p, source):
    family = f"settings.families[{p}.extends]"
    profile_keys = f'(has({p}.vars)?{p}.vars.map(k,k):[])'
    family_keys = f'(has({family}.vars)?{family}.vars.map(k,k).filter(k,!has({p}.vars)||!(k in {p}.vars)):[])'
    keys = f"({profile_keys}+{family_keys})"
    chosen = f'(has({p}.vars)&&k in {p}.vars?{p}.vars[k]:{family}.vars[k])'
    value = f'({chosen}.startsWith("label:")?(({chosen}.substring(6)) in {source}.labels?{source}.labels[{chosen}.substring(6)]:""):{chosen})'
    entry = obj({"key": "k", "value": value,
                 "missing": f'{chosen}.startsWith("label:")&&!(({chosen}.substring(6)) in {source}.labels)'})
    return f"{keys}.map(k,{entry})"


def raw_title(i):
    return (f'(has({i}.query)?{i}.query.title:has({i}.panel)&&has({i}.panel.title)?{i}.panel.title:'
            f'has({i}.panel)?"Panel "+string({i}.panel.panel_id):has({i}.active_alerts)?"Active alerts":'
            f'has({i}.compare)?"Comparison "+{i}.compare.offset:has({i}.explore)?"Explore":"Dashboard")')


def query_matchers(i, source):
    return map_from_pairs(f'{i}.query.matchers.map(k,json_encode(k)+":"+json_encode({source}.labels[k]))')


def alert_matchers(i, source):
    labels = f'(has({i}.active_alerts.filter_labels)?{i}.active_alerts.filter_labels:["kubernetes_cluster_name","team","category"])'
    return map_from_pairs(f'{labels}.map(k,json_encode(k)+":"+json_encode({source}.labels[k]))')


def capped_query(i, fields):
    """Query module params carrying the plan's effective summary cap (GRL-11):
    a logs query gets limits.max_log_lines as its limit, a metrics query gets
    limits.max_series. The plan must have bound "limits"."""
    logs = obj(fields | {"limit": "limits.max_log_lines"})
    metrics = obj(fields | {"max_series": "limits.max_series"})
    return f'({i}.query.kind=="logs_range"?{logs}:{metrics})'


def build_plan_transition(p, seq, source, raw_items, variant, cap=False, dynamic=False, ref_items=None):
    before = milliseconds("duration(settings.defaults.window.before)")
    after = milliseconds("duration(settings.defaults.window.after)")
    after_cap = milliseconds("duration(settings.defaults.window.after_cap)")
    max_window = milliseconds("duration(settings.defaults.window.max)")
    base_from = f"({source}.starts_ms-{before})"
    base_to = (f"(({source}.anchor_ms+{after_cap})<({source}.anchor_ms>{source}.starts_ms+{after}?"
               f"{source}.anchor_ms:{source}.starts_ms+{after})?{source}.anchor_ms+{after_cap}:"
               f"({source}.anchor_ms>{source}.starts_ms+{after}?{source}.anchor_ms:{source}.starts_ms+{after}))")
    plan_from = f"((plan_to_ms)-({base_from})>{max_window}?(plan_to_ms)-{max_window}:{base_from})"
    limits = obj({k: effective_limit(p, k) for k in
                  ["run_timeout", "comment_timeout", "max_renders", "max_renders_total",
                   "max_items", "max_comment_bytes", "max_series", "max_log_lines", "max_alerts"]})
    vars_e = var_entries(p, source)
    vars_map = map_from_pairs(f've.filter(e,!e.missing).map(e,json_encode(e.key)+":"+json_encode(e.value))')
    if cap:
        plan = obj({
            "variant": variant, "items": "[]", "from_ms": "plan_from_ms", "to_ms": "plan_to_ms",
            "anchor_ms": f"{source}.anchor_ms", "suppressed_before": d("suppressed", None),
            "settings_revision": "settings_revision", "source": source,
            "dashboard": f'{d("plans", None)}.full.dashboard',
            "header": obj({"profile": f"{p}.name", "seq": seq, "settings_revision": "settings_revision",
                           "runbook_url": f"{source}.runbook_url", "runbook_prefixes": "settings.links.runbook_prefixes",
                           "links_base": "settings.links.grafana_base"}),
            "limits": "limits", "omitted": "[]",
        })
        data = data_expr(seq, '"started"', '""', '""', plans=pending_put(d("plans", None), seq, plan),
                         pending="{}", renders=f'{d("renders", None)}+0', profile=f"{p}.name",
                         settings_revision="settings_revision", status='"running"', cap_posted="true", suppressed="0")
        out = transition(data, state='"running"', note='"started"',
                         calls=f'[{note_call(seq, "plan", "{}", cap=True)}]')
        return binds([("plan_to_ms", base_to), ("plan_from_ms", plan_from), ("limits", limits),
                      ("ve", vars_e), ("vars_map", vars_map), ("plan", plan)], out)
    def scoped_of(items):
        return f'{items}.filter(i,{variant}=="full"||has(i.query)||has(i.active_alerts)||has(i.explore)||has(i.link))'

    scoped = scoped_of(raw_items)
    # F-1001 (E-53, answer (b), P-85): an explore.from or compare.items
    # reference resolves to the plan's own list first, then to the profile's
    # full item list; on a duplicate id the plan's entry wins (GRL-27).
    ref_pool = f'(scoped+{scoped_of(ref_items or raw_items)}.filter(x,!(x.id in scoped.map(y,y.id))))'

    def eligible(i, items="ref_pool"):
        required_vars = f'(has({p}.required_vars)?{p}.required_vars:settings.families[{p}.extends].required_vars)'
        panel_ok = f've.all(e,!e.missing)&&{required_vars}.all(k,ve.exists(e,e.key==k&&!e.missing&&e.value!=""&&e.value!="All"))'
        query_ok = f'{i}.query.matchers.all(k,(k in {source}.labels))'
        active_labels = f'(has({i}.active_alerts.filter_labels)?{i}.active_alerts.filter_labels:["kubernetes_cluster_name","team","category"])'
        active_ok = f'{active_labels}.all(k,(k in {source}.labels))'
        explore_ref = f'{items}.filter(x,x.id=={i}.explore.from)'
        explore_ok = f'({explore_ref}).all(x,!has(x.query)||x.query.matchers.all(k,(k in {source}.labels)))'
        refs = f'{items}.filter(x,x.id in {i}.compare.items)'
        compare_ok = f'{refs}.exists(x,has(x.panel)?ve.all(e,!e.missing):x.query.matchers.all(k,(k in {source}.labels)))'
        return (f'(has({i}.panel)?{panel_ok}:has({i}.link)?ve.all(e,!e.missing):'
                f'has({i}.query)?{query_ok}:has({i}.active_alerts)?{active_ok}:'
                f'has({i}.explore)?{explore_ok}:has({i}.compare)?{compare_ok}:true)')

    eligible_all = f"scoped.filter(i,{eligible('i')})"
    eligible_refs = f"(eligible_all+ref_pool.filter(x,!(x.id in scoped.map(y,y.id))).filter(i,{eligible('i')}))"
    eligible_items = "eligible_all.slice(0,(size(eligible_all)<limits.max_items?size(eligible_all):limits.max_items))"
    omitted_all = 'scoped.filter(i,!((i.id) in eligible_all.map(x,x.id))).map(i,' + obj({"id": "i.id", "title": raw_title("i"), "note": '"missing_label"'}) + ")"
    omitted_budget = '(limits.max_items-size(eligible_items)<0?0:limits.max_items-size(eligible_items))'
    omitted = f'{omitted_all}.slice(0,(({omitted_budget})<size(omitted_all)?({omitted_budget}):size(omitted_all)))'

    def position(i, items="eligible_items"):
        return f'{items}.filter(j,size(json_encode({items}).split(json_encode(j))[0])<size(json_encode({items}).split(json_encode({i}))[0]))'

    def render_marks_for(j, refs="ref_panels", remaining="remaining"):
        pos = position("r", refs)
        return f'{refs}.filter(r,{pos}.size()<{remaining}).map(r,0)'

    def item_builder(i):
        before = position(i)
        before_weights = (f'{before}.map(j,has(j.panel)?[0]:has(j.compare)?'
                          f'eligible_refs.filter(x,x.id in j.compare.items&&has(x.panel)).map(x,0):[])')
        renders_before = f'(size(json_encode({before_weights}).split("0"))-1)'
        budget_total = (f'((limits.max_renders<limits.max_renders_total-{d("renders", None)}?'
                        f'limits.max_renders:limits.max_renders_total-{d("renders", None)})<0?0:'
                        f'(limits.max_renders<limits.max_renders_total-{d("renders", None)}?'
                        f'limits.max_renders:limits.max_renders_total-{d("renders", None)}))')
        remaining = f'(({budget_total})-({renders_before})<0?0:({budget_total})-({renders_before}))'
        window_kind = f'(has({i}.window)?{i}.window:has(settings.families[{p}.extends].window)?settings.families[{p}.extends].window:"alert")'
        lookback_ms = milliseconds(f'duration({window_kind}.substring(9))')
        raw_from = f'({window_kind}.startsWith("lookback:")?{source}.starts_ms-{lookback_ms}:{window_kind}=="since_previous"?{d("last_anchor_ms", None)}:plan_from_ms)'
        raw_to = f'({window_kind}=="since_previous"?{source}.anchor_ms:plan_to_ms)'
        item_from = f'(({raw_to})-({raw_from})>{max_window}?({raw_to})-{max_window}:{raw_from})'
        item_to = raw_to
        compare_refs = f'(has({i}.compare)?eligible_refs.filter(x,x.id in {i}.compare.items):[])'
        ref_panels = f'compare_refs.filter(x,has(x.panel))'
        ref_queries = f'compare_refs.filter(x,has(x.query))'
        render_marks = (f'(has({i}.panel)&&settings.render.mode=="enabled"?(remaining>0?[0]:[]):has({i}.compare)&&settings.render.mode=="enabled"?'
                        f'{render_marks_for(i)}:[])')
        rendered = f"size(render_marks)>0"
        attachment = (f'"aegis-"+hex16({d("instance", None)}+":"+{seq}+":"+{i}.id+":"+string(item_from)+":"+'
                      f'string(item_to))+"-"+{i}.id+".png"')
        compare_attach = (f'"aegis-"+hex16({d("instance", None)}+":"+{seq}+":"+r.id+":"+string(item_from-offset_ms)+":"+'
                          f'string(item_to-offset_ms))+"-"+r.id+".png"')
        offset_ms = f'(has({i}.compare)?{milliseconds(f"duration({i}.compare.offset)")}:0)'
        compare_template = f'"enrich."+{p}.name+"."+r.id'
        compare_link = (f'(has(r.panel)?{dashboard_link("r.panel.dashboard", "vars_map", "item_from-offset_ms", "item_to-offset_ms")}:'
                        f'{explore_link(compare_template, "r.query.datasource", "item_from-offset_ms", "item_to-offset_ms")})')
        compare_links = f'compare_refs.map(r,{compare_link}).filter(x,x!="").join("\\n")'
        link = (f'(has({i}.panel)?{dashboard_link(f"{i}.panel.dashboard", "vars_map", "item_from", "item_to")}:'
                f'has({i}.link)?{dashboard_link(f"{i}.link.dashboard", "vars_map", "item_from", "item_to")}:'
                f'has({i}.query)?query_href:has({i}.active_alerts)?active_href:'
                f'has({i}.compare)?compare_links:has({i}.explore)?explore_href:"")')
        query_params = capped_query(i, {"datasource": f"{i}.query.datasource", "kind": f"{i}.query.kind",
                                        "template_id": f'"enrich."+{p}.name+"."+{i}.id',
                                        "matchers": query_matchers(i, source),
                                        "params": f'(has({i}.query.params)?{i}.query.params:{{}})'})
        compare_item = (f'(has(r.panel)?' + obj({"id": "r.id", "panel": "r.panel", "attachment": compare_attach}) +
                        ":" + obj({"id": "r.id", "query": capped_query("r", {
                            "datasource": "r.query.datasource", "kind": "r.query.kind",
                            "template_id": f'"enrich."+{p}.name+"."+r.id',
                            "matchers": query_matchers("r", source),
                            "params": '(has(r.query.params)?r.query.params:{})'})}) + ")")
        params = (f'(has({i}.panel)?' + obj({"ticket": f"{source}.ticket", "item": obj({"panel": f"{i}.panel"}),
                                               "vars": "vars_map", "attachment": "attachment", "size": "settings.render.size"}) +
                  f':has({i}.query)?' + obj({"ticket": f"{source}.ticket", "item": obj({"query": query_params}), "vars": "vars_map"}) +
                  f':has({i}.active_alerts)?' + obj({"matchers": alert_matchers(i, source), "datasource": "imports.grafana.datasources.alerts",
                                                        "max_alerts": "limits.max_alerts"}) +
                  f':has({i}.compare)?' + obj({"ticket": f"{source}.ticket", "offset_ms": offset_ms,
                                                  "vars": "vars_map", "size": "settings.render.size",
                                                  "items": f"compare_refs.filter(r,settings.render.mode==\"enabled\"||has(r.query)).map(r,{compare_item})"}) + ":{})")
        target = (f'(has({i}.query)||has({i}.panel)&&settings.render.mode=="enabled"&&rendered?"context_alert":'
                  f'has({i}.active_alerts)?"snapshot_active_alerts":has({i}.compare)&&'
                  f'(size(ref_queries)>0||settings.render.mode=="enabled"&&rendered)?"compare_past_period":"")')
        explore_query = f'ref_pool.filter(x,x.id=={i}.explore.from)[0]'
        explore_href = (f'(has({i}.explore)?' +
                        explore_link(f'"enrich."+{p}.name+"."+{i}.explore.from',
                                     f'{explore_query}.query.datasource', "item_from", "item_to") + ':"")')
        query_href = (f'(has({i}.query)?' +
                      explore_link(f'"enrich."+{p}.name+"."+{i}.id',
                                   f'{i}.query.datasource', "item_from", "item_to") + ':"")')
        active_href = f'(dashboard==""?"":{dashboard_link("dashboard", "vars_map", "item_from", "item_to")})'
        pure_text = '""'
        render_slot = '(has(i.panel)||has(i.compare)&&params.items.exists(r,has(r.panel)))'
        # ENR-17 as amended by P-162 (owner answer E-80 to blocker F-1215,
        # option (a) of D-241): an item that needs no call (an explore or link
        # item, or a panel or compare item built as a text item with a link
        # under render.mode disabled (ENR-5) or past the render budget
        # (ENR-15)) produced content, so a links-only plan posts its comment.
        initial = obj({"outcome": '"complete"', "class": '(remaining==0&&render_slot?"limit":"")',
                       "code": '(remaining==0&&render_slot?"budget_exceeded":"")',
                       "text": "md_prepared(pure_text,text_cap)", "attachment": '""', "attachments": "[]",
                       "link": "link", "note": '""', "content": "true"})
        item = obj({"id": f"{i}.id", "kind": '(has(i.panel)?"panel":has(i.query)?"query":has(i.active_alerts)?"active_alerts":has(i.compare)?"compare":has(i.explore)?"explore":"link")',
                    "slot": f'"item."+string(before.size())', "title": raw_title(i), "attachment": "attachment",
                    "from_ms": "item_from", "to_ms": "item_to", "target": "target", "params": "params",
                    "render_slot": "render_slot", "render_marks": "render_marks", "initial": "initial", "link": "link"})
        return binds([
            ("before", before), ("renders_before", renders_before), ("remaining", remaining),
            ("window_kind", window_kind), ("item_from", item_from), ("item_to", raw_to),
            ("compare_refs", compare_refs), ("ref_panels", ref_panels), ("ref_queries", ref_queries),
            ("offset_ms", offset_ms), ("render_marks", render_marks), ("rendered", rendered),
            ("attachment", attachment), ("compare_links", compare_links),
            ("query_href", query_href), ("active_href", active_href), ("explore_href", explore_href),
            ("link", link), ("params", params), ("target", target), ("render_slot", render_slot),
            ("pure_text", pure_text), ("initial", initial),
        ], item)

    dashboard_items = f'{raw_items}.filter(i,has(i.panel)||has(i.link))'
    dashboard = f'(size({dashboard_items})>0?(has({dashboard_items}[0].panel)?{dashboard_items}[0].panel.dashboard:{dashboard_items}[0].link.dashboard):"")'
    raw_built_items = f"eligible_items.map(i,{item_builder('i')})"
    public_fields = ["id", "kind", "slot", "title", "attachment", "from_ms", "to_ms", "target", "params", "render_slot", "render_marks", "link"]
    built_items = f"raw_built_items.map(i,{obj({k: 'i.'+k for k in public_fields})})"
    plan = obj({
        "variant": variant, "items": "items", "from_ms": "plan_from_ms", "to_ms": "plan_to_ms",
        "anchor_ms": f"{source}.anchor_ms", "suppressed_before": d("suppressed", None),
        "settings_revision": "settings_revision", "source": source, "dashboard": dashboard,
        "header": obj({"profile": f"{p}.name", "seq": seq, "settings_revision": "settings_revision",
                       "runbook_url": f"{source}.runbook_url", "runbook_prefixes": "settings.links.runbook_prefixes",
                       "links_base": "settings.links.grafana_base"}),
        "limits": "limits", "omitted": "omitted",
    })
    new_plans = pending_put(d("plans", None), seq, plan)
    marks_count = f'(size(json_encode(items.map(i,i.render_marks)).split("0"))-1)'
    pure_pending = map_from_pairs('raw_built_items.filter(i,i.target=="").map(i,json_encode(i.id)+":"+json_encode(i.initial))')
    all_pending = map_from_pairs('omitted.map(o,json_encode(o.id)+":"+json_encode(' + obj({
        "outcome": '"complete"', "class": '""', "code": '""', "text": '""',
        "attachment": '""', "attachments": "[]", "link": '""', "note": '"missing_label"', "content": "false"}) + '))')
    merged_pending = (f'json_decode(bytes("{{"+{pure_pending}.map(k,json_encode(k)+":"+json_encode({pure_pending}[k])).join(",")+'
                      f'(size({pure_pending})>0&&size({all_pending})>0?",":"")+'
                      f'{all_pending}.map(k,json_encode(k)+":"+json_encode({all_pending}[k])).join(",")+"}}"))')
    if cap:
        raw_built_items = "[]"
        built_items = "[]"
        omitted = "[]"
        plan = obj({
            "variant": variant, "items": "[]", "from_ms": "plan_from_ms", "to_ms": "plan_to_ms",
            "anchor_ms": f"{source}.anchor_ms", "suppressed_before": d("suppressed", None),
            "settings_revision": "settings_revision", "source": source,
            "dashboard": f'{d("plans", None)}.full.dashboard',
            "header": obj({"profile": f"{p}.name", "seq": seq, "settings_revision": "settings_revision",
                           "runbook_url": f"{source}.runbook_url", "runbook_prefixes": "settings.links.runbook_prefixes",
                           "links_base": "settings.links.grafana_base"}),
            "limits": "limits", "omitted": "[]",
        })
        new_plans = pending_put(d("plans", None), seq, plan)
        merged_pending = "{}"
        marks_count = "0"

    note_call_expr = note_call(seq, "plan", merged_pending, cap=cap, expand_attachments=False)
    item_calls = 'items.filter(i,i.target!="").map(i,' + obj({
        "slot": "i.slot", "target": "i.target",
        "args": obj({"params": "i.params", "plan_key": f'{d("instance", None)}+":"+{seq}',
                     "window": obj({"from_ms": "i.from_ms", "to_ms": "i.to_ms"}),
                     "budget": obj({"max_renders": "size(i.render_marks)"})}),
        "timeout": "limits.run_timeout"}) + ")"
    calls = f'[{note_call_expr}]' if cap else f'(size(items.filter(i,i.target!=""))==0?[{note_call_expr}]:{item_calls})'
    overrides = {
        "plans": new_plans, "pending": merged_pending,
        "renders": f'{d("renders", None)}+({marks_count})',
        "profile": f"{p}.name", "settings_revision": "settings_revision",
        "status": '"running"',
    }
    if dynamic:
        overrides["slices"] = f'(has({d("plans", None)}.full)?{d("slices", None)}+1:{d("slices", None)})'
        overrides["last_anchor_ms"] = f"{source}.anchor_ms"
        overrides["suppressed"] = f'(has({d("plans", None)}.full)?0:{d("suppressed", None)})'
    elif seq != '"full"':
        if not cap:
            overrides["slices"] = f'{d("slices", None)}+1'
            overrides["last_anchor_ms"] = f"{source}.anchor_ms"
        else:
            overrides["cap_posted"] = "true"
        overrides["suppressed"] = "0"
    if cap:
        overrides["cap_posted"] = "true"
        overrides["suppressed"] = "0"
    data = data_expr(seq, '"started"', '""', '""', **overrides)
    out = transition(data, state='"running"', note='"started"', calls=calls)
    # A list with no usable item is not an empty plan: it is a visible missing-label skip.
    if not cap:
        missing_label = skip(seq, '"missing_label"')
        out = f'(size(eligible_items)==0?{missing_label}:{out})'
    return binds([
        ("plan_to_ms", base_to), ("plan_from_ms", plan_from),
        ("limits", limits), ("ve", vars_e), ("vars_map", vars_map), ("scoped", scoped),
        ("ref_pool", ref_pool), ("eligible_all", eligible_all), ("eligible_refs", eligible_refs),
        ("eligible_items", eligible_items),
        ("omitted_all", omitted_all), ("omitted", omitted),
        ("text_cap", text_cap("size(eligible_items)+size(omitted)")),
        ("dashboard_items", dashboard_items), ("dashboard", dashboard),
        ("raw_built_items", raw_built_items), ("items", built_items), ("plan", plan),
    ], out)


def pending_entry(item, pending=None):
    # pending is accepted for source compatibility; entries always carry all
    # fields required by ticket_note and by the record-bounds checks.
    return obj({k: f"{item}.{k}" for k in
                ["outcome", "class", "code", "text", "attachment", "attachments", "link", "note", "content"]})


def note_item(item, pending, attachment=None, with_text="true"):
    if attachment is None:
        attachment = f"{pending}[{item}.id].attachment"
    base = {"id": f"{item}.id", "title": f"{item}.title",
            "text": f'({with_text}?{pending}[{item}.id].text:"")',
            "attachment": attachment,
            "link": f'({with_text}?{pending}[{item}.id].link.split("\\n").join(" "):"")',
            "note": f'({with_text}?{pending}[{item}.id].note:"")'}
    without_error = obj(base)
    with_error = obj(base | {"error": obj({
        "class": f"{pending}[{item}.id].class", "code": f"{pending}[{item}.id].code"})})
    return f'({with_text}&&{pending}[{item}.id].class!=""?{with_error}:{without_error})'


def note_items_single(plan, pending):
    normal = f"{plan}.items.map(i,{note_item('i', pending)})"
    omitted = f"{plan}.omitted.map(i,{note_item('i', pending)})"
    return f"({normal}+{omitted})"


def note_items(plan, pending):
    def encoded(item):
        attachments = f'(has({pending}[{item}.id].attachments)?{pending}[{item}.id].attachments:[])'
        expanded = (f'{attachments}.map(a,json_encode({note_item(item, pending, "a", "a=="+attachments+"[0]")})).join(",")')
        return f'(size({attachments})>0?{expanded}:json_encode({note_item(item, pending)}))'

    normal = f'{plan}.items.map(i,{encoded("i")}).filter(x,x!="").join(",")'
    omitted = f'{plan}.omitted.map(i,{encoded("i")}).filter(x,x!="").join(",")'
    entries = f'({normal}+(size({plan}.items)>0&&size({plan}.omitted)>0?",":"")+{omitted})'
    return f'json_decode(bytes("["+{entries}+"]"))'


def note_call(seq, plan, pending, cap=False, expand_attachments=True):
    marker = f'"Aegis-Enrichment-ID: v1:"+{d("instance", None)}+":"+{seq}'
    cap_link = f'({plan}.dashboard==""?"":{dashboard_link(f"{plan}.dashboard", "vars_map", f"{plan}.from_ms", f"{plan}.to_ms")})'
    items = "[]" if cap else note_items(plan, pending) if expand_attachments else note_items_single(plan, pending)
    fields = {
        "ticket": f"{plan}.source.ticket", "marker": marker, "header": f"{plan}.header",
        "items": items,
        "suppressed_before": f"{plan}.suppressed_before",
        "max_comment_bytes": f"{plan}.limits.max_comment_bytes",
    }
    if cap:
        fields["cap"] = obj({"slices": d("slices", None), "suppressed_total": d("suppressed_total", None),
                             "link": cap_link})
    return obj({"slot": '"note"', "target": '"ticket_note"',
                "args": obj({"params": obj(fields), "plan_key": f'{d("instance", None)}+":"+{seq}',
                             "window": obj({"from_ms": f"{plan}.from_ms", "to_ms": f"{plan}.to_ms"}),
                             "budget": obj({"max_renders": "0"})}),
                "timeout": f"{plan}.limits.comment_timeout"})


def base_plan_outcome(plan, pending):
    any_timeout = f'{plan}.items.exists(i,(i.slot in slots)&&slots[i.slot].status=="timed_out")'
    any_partial = f'{plan}.items.exists(i,(i.id in {pending})&&({pending}[i.id].outcome=="failed"||{pending}[i.id].outcome=="partial"))'
    return f'({any_timeout}?"partial_timeout":{any_partial}?"partial":"complete")'


def finish_ready(seq, plan, pending, closing, ignore_slot='""', cancel=None, renders=None):
    counted = {} if renders is None else {"renders": renders}
    ready = f'{plan}.items.all(i,i.slot=={ignore_slot}||!(i.slot in slots)||slots[i.slot].status!="armed")'
    has_content = f'{plan}.items.exists(i,(i.id in {pending})&&{pending}[i.id].content)'
    running_data = data_expr(seq, '"started"', '""', '""', pending=pending,
                             status=f'({closing}?"closing":"running")', **counted)
    running = transition(running_data, state=f'({closing}?"closing":"running")', note='"started"',
                         calls=f'[{note_call(seq, plan, pending)}]', cancel=cancel)
    failed_plans = set_outcome(d("plans", None), seq, '"failed"')
    failed_data = data_expr(seq, '"failed"', '""', '"failed"', plans=failed_plans, pending="{}",
                            status=f'({closing}?"closed":{seq}=="cap"?"capped":"open")', **counted)
    failed_open = transition(failed_data, state=f'({seq}=="cap"?"capped":"open")', note='"failed"', cancel=cancel)
    failed_close = transition(failed_data, state='"closed"', note='"failed"', cancel=cancel,
                              result=obj({"outcome": '"closed"'}))
    failed = f'({closing}?{failed_close}:{failed_open})'
    waiting_data = data_expr(seq, '"started"', '""', '""', pending=pending, **counted)
    waiting = transition(waiting_data, note='"started"', cancel=cancel)
    return f'({ready}?({has_content}?{running}:{failed}):{waiting})'


def result_entry(item, plan):
    output_items = '(has(result.output.items)?result.output.items:[])'
    texts = 'output_items.map(x,has(x.text)?x.text:"").filter(x,x!="").join("\\n")'
    attachments = 'output_items.filter(x,has(x.attachment)&&x.attachment!="").map(x,x.attachment)'
    errors = 'output_items.filter(x,has(x.error)&&has(x.error.class)&&x.error.class!="").map(x,x.error)'
    result_class = '(has(result.error)&&has(result.error.class)?result.error.class:errors.size()>0?errors[0].class:result.status=="ok"?"":"transition_error")'
    result_code = '(has(result.error)&&has(result.error.code)?result.error.code:errors.size()>0?errors[0].code:"")'
    output_outcome = '(has(result.output.outcome)?result.output.outcome:"failed")'
    # ENR-17 as amended by P-162: an item with a call produced content when it
    # carries a text or an attachment, or when its query or active_alerts call
    # answered ok with an outcome other than failed. The item with content of
    # ticket_note's cut order (GRL-28, P-124) is a separate notion.
    any_content = (f'(result.status=="ok"&&{output_outcome}!="failed"&&'
                   f'(texts!=""||attachments.size()>0||{item}.kind=="query"||{item}.kind=="active_alerts"))')
    notes = 'output_items.filter(x,has(x.note)&&(x.note=="no data"||x.note=="missing_label"||x.note=="truncated"||x.note=="panel_not_found"||x.note=="dashboard_not_found")).map(x,x.note)'
    result_note = '(result_class=="uncertain"?"upload outcome unknown":size(notes)>0?notes[0]:"")'
    text = 'md_prepared(texts,cap)'
    entry = obj({
        "outcome": f'(!any_content?"failed":{output_outcome}=="partial"?"partial":"complete")',
        "class": '(errors.size()>0||!any_content?result_class:"")',
        "code": '(errors.size()>0||!any_content?result_code:"")',
        "text": "text", "attachment": '(attachments.size()>0?attachments[0]:"")', "attachments": "attachments",
        "link": f"{item}.link", "note": "result_note", "content": "any_content",
    })
    return binds([
        ("output_items", output_items), ("texts", texts), ("attachments", attachments),
        ("errors", errors), ("result_class", result_class), ("result_code", result_code),
        ("output_outcome", output_outcome), ("any_content", any_content), ("notes", notes),
        ("result_note", result_note), ("cap", text_cap(f"size({plan}.items)+size({plan}.omitted)")),
        ("text", text),
    ], entry)


def finalize_note(seq, plan):
    output_items = '(has(result.output.items)?result.output.items:[])'
    errors = 'output_items.filter(x,has(x.error)&&has(x.error.class)).map(x,x.error)'
    error_class = '(has(result.error)&&has(result.error.class)?result.error.class:errors.size()>0?errors[0].class:"")'
    output_outcome = '(has(result.output.outcome)?result.output.outcome:"failed")'
    uncertain = '(error_class=="uncertain")'
    succeeded = f'(result.status=="ok"&&{output_outcome}!="failed")'
    outcome = f'({uncertain}?"uncertain":{succeeded}?{base_plan_outcome(plan, d("pending", None))}:"failed")'
    plans = set_outcome(d("plans", None), seq, outcome)
    closing = '(state=="closing")'
    data = data_expr(seq, f'({outcome}=="failed"?"failed":"done")', '""', outcome,
                     plans=plans, pending="{}",
                     status=f'({closing}?"closed":{seq}=="cap"?"capped":"open")')
    open_result = transition(data, state=f'({seq}=="cap"?"capped":"open")', note=f'({outcome}=="failed"?"failed":"done")')
    close_result = transition(data, state='"closed"', note=f'({outcome}=="failed"?"failed":"done")',
                              result=obj({"outcome": '"closed"'}))
    return binds([("output_items", output_items), ("errors", errors), ("error_class", error_class),
                  ("output_outcome", output_outcome), ("uncertain", uncertain),
                  ("succeeded", succeeded), ("outcome", outcome)],
                 f'({closing}?{close_result}:{open_result})')


def result_transition():
    seq = f'{d("plans", None)}.map(k,k).filter(k,!("outcome" in {d("plans", None)}[k]))[0]'
    plan = f'{d("plans", None)}[seq]'
    item = 'plan.items.filter(i,i.slot==slot)[0]'
    entry = result_entry("item", "plan")
    new_pending = pending_put(d("pending", None), "item.id", "entry")
    # F-973 (ENR-15): data.renders counts the renders issued. The plan
    # reserves the item's render marks when it is written; the item's result
    # replaces its reservation with the renders the module reports in
    # output.cost.renders (0 when the result carries no cost). A slot cancelled
    # by the waiting skip or by close keeps its reservation: its render may
    # have been issued.
    issued = ('(has(result.output)&&type(result.output)==map&&has(result.output.cost)&&type(result.output.cost)==map&&'
              'has(result.output.cost.renders)&&type(result.output.cost.renders) in [int,double]?int(result.output.cost.renders):0)')
    counted = f'({d("renders", None)}-size(item.render_marks)+{issued})'
    new_renders = f'({counted}<0?0:{counted})'
    item_result = binds([("item", item), ("entry", entry), ("new_pending", new_pending), ("new_renders", new_renders)],
                        finish_ready("seq", "plan", "new_pending", '(state=="closing")', renders="new_renders"))
    return binds([("seq", seq), ("plan", plan)],
                 f'(slot=="note"?{finalize_note("seq", "plan")}:{item_result})')


def waiting_transition():
    seq = f'{d("plans", None)}.map(k,k).filter(k,!("outcome" in {d("plans", None)}[k]))[0]'
    plan = f'{d("plans", None)}[seq]'
    item = 'plan.items.filter(i,i.slot==slot)[0]'
    long_wait = '(has(settings.render_wait_max)?timestamp(event.waiting.expected_start)-event.at>duration(settings.render_wait_max):timestamp(event.waiting.expected_start)-event.at>duration("5m"))'
    # A render-wait item produced content (P-87, listed in ENR-17 by P-162).
    entry = obj({"outcome": '"failed"', "class": '"rate_limited"', "code": '"render_wait"',
                 "text": '""', "attachment": '""', "attachments": "[]", "link": "item.link",
                 "note": '""', "content": "true"})
    new_pending = pending_put(d("pending", None), "item.id", "entry")
    cancel = '["__slot__"]'.replace('"__slot__"', "slot")
    skipped = binds([("seq", seq), ("plan", plan), ("item", item), ("entry", entry),
                     ("new_pending", new_pending)],
                    finish_ready("seq", "plan", "new_pending", '(state=="closing")',
                                 ignore_slot="slot", cancel=cancel))
    defer = obj({"state": "state", "data": "data", "note": '"done"'})
    render_slot = '(slot!="note"&&plan.items.exists(i,i.slot==slot&&i.render_slot))'
    return binds([("seq", seq), ("plan", plan)],
                 f'({render_slot}&&{long_wait}?{skipped}:{defer})')


def close_transition():
    seq = f'{d("plans", None)}.map(k,k).filter(k,!("outcome" in {d("plans", None)}[k]))[0]'
    plan = f'{d("plans", None)}[seq]'
    in_flight = f'{d("plans", None)}.exists(k,!("outcome" in {d("plans", None)}[k]))'
    armed_items = 'plan.items.filter(i,(i.slot in slots)&&slots[i.slot].status=="armed").map(i,i.slot)'
    cancel = f'({armed_items}+(has(slots.note)&&slots.note.status=="armed"?["note"]:[]))'
    abandoned_plans = set_outcome(d("plans", None), seq, '"abandoned_closed"')
    abandon_data = data_expr(seq, '"done"', '""', '"abandoned_closed"', plans=abandoned_plans,
                             pending="{}", status='"closed"')
    abandon = transition(abandon_data, state='"closed"', note='"done"', cancel=cancel,
                         result=obj({"outcome": '"closed"'}))
    finish_data = data_expr(seq, '"done"', '""', '""', status='"closing"')
    finish = transition(finish_data, state='"closing"', note='"done"')
    running = binds([("seq", seq), ("plan", plan)],
                    f'(settings.defaults.repeat.on_closed=="abandon"?{abandon}:{finish})')
    closed_data = data_expr('""', '"done"', '""', '""', status='"closed"')
    closed = transition(closed_data, state='"closed"', note='"done"', result=obj({"outcome": '"closed"'}))
    return f'({in_flight}?{running}:{closed})'


def valid_common(repeat=False):
    required = ["schema_version", "ticket", "link", "episode", "alertname", "labels", "starts_at", "runbook_url", "created_at"]
    checks = [f"has(event.data.{name})" for name in required]
    checks += [
        "type(event.data.schema_version)==int", "event.data.schema_version==1",
        "type(event.data.ticket)==string", "event.data.ticket!=\"\"",
        "type(event.data.link)==string", "type(event.data.episode)==string",
        "type(event.data.alertname)==string", "type(event.data.labels)==map",
        "event.data.labels.all(k,type(event.data.labels[k])==string)",
        "type(event.data.starts_at)==string", "ts_valid(event.data.starts_at)", "type(event.data.runbook_url)==string",
        "type(event.data.created_at)==string", "ts_valid(event.data.created_at)",
        "(!has(event.data.labels_truncated)||type(event.data.labels_truncated)==bool)",
    ]
    if repeat:
        checks += ["has(event.data.status)", "type(event.data.status)==string",
                   "(!has(event.data.snoozed)||type(event.data.snoozed)==bool)"]
    return "(" + "&&".join(checks) + ")"


def selected_profile(p, source, is_created, is_repeat):
    enabled = f'(!has({p}.enabled)||{p}.enabled)'
    pilot = f'(!has(settings.pilot)||size(settings.pilot.profiles)==0||{p}.name in settings.pilot.profiles)'
    in_scope = (f'(has({source}.labels.kubernetes_cluster_name)&&{source}.labels.kubernetes_cluster_name in {p}.scope.clusters&&'
                f'has({source}.labels.namespace)&&{source}.labels.namespace in {p}.scope.namespaces)')
    variant = f'({in_scope}?"full":{p}.scope.nonprod)'
    full_items = f'(has({p}.items)?{p}.items:settings.families[{p}.extends].items)'
    repeat_items = (f'(has({p}.repeat)&&has({p}.repeat.items)?{p}.repeat.items:'
                    f'settings.families[{p}.extends].repeat.items)')
    plan_seq = f'(has({d("plans", None)}.full)?"slice-"+string({d("slices", None)}+1):"full")'
    plan_items = f'(has({d("plans", None)}.full)?{repeat_items}:{full_items})'
    stored_source = narrow_source(p, source, full_items, repeat_items)
    new_plan = build_plan_transition(p, plan_seq, "stored_source", plan_items, "variant", dynamic=True,
                                     ref_items=full_items)
    cap = build_plan_transition(p, '"cap"', "stored_source", "[]", "variant", cap=True)
    min_interval = milliseconds(f"duration({effective_repeat(p, 'min_interval')})")
    max_slices = effective_repeat(p, "max_slices")
    max_skip = skip('""', '"max_slices"')
    flight_skip = skip('""', '"in_flight"', suppressed=True)
    interval_skip = skip('""', '"min_interval"', suppressed=True)
    created_skip = skip('""', '""')
    action = (f'(!has({d("plans", None)}.full)?"plan":{is_created}?"created":'
              f'{d("cap_posted", None)}?"max":'
              f'{d("plans", None)}.exists(k,!("outcome" in {d("plans", None)}[k]))?"in_flight":'
              f'{source}.anchor_ms-{d("last_anchor_ms", None)}<{min_interval}?"min_interval":'
              f'{d("slices", None)}>={max_slices}?"cap":"plan")')
    admitted = bind("action", action,
                    '(action=="created"?'+created_skip+':action=="max"?'+max_skip+
                    ':action=="in_flight"?'+flight_skip+':action=="min_interval"?'+interval_skip+
                    ':action=="cap"?'+cap+':'+new_plan+')')
    def selection_skip(reason):
        return transition(data_expr('""', '"skipped"', reason, '""', profile=f"{p}.name",
                                    settings_revision="settings_revision"), note=reason)
    disabled_skip = selection_skip('"disabled"')
    pilot_skip = selection_skip('"not_in_pilot"')
    scope_skip = selection_skip('"out_of_scope"')
    return binds([("stored_source", stored_source), ("variant", variant)],
                 f'(!{enabled}?{disabled_skip}:!{pilot}?{pilot_skip}:variant=="skip"?{scope_skip}:{admitted})')


def event_transition():
    created = '(event.subject=="aegis.ticket")'
    repeat = '(event.subject=="aegis.ticket.repeat")'
    refresh = '(event.subject=="aegis.enrich.refresh")'
    closed = '(event.subject=="aegis.ticket.closed")'
    common = f'({created}?{valid_common(False)}:{repeat}?{valid_common(True)}:false)'
    refresh_valid = '(type(event.data)==map&&has(event.data.ticket)&&type(event.data.ticket)==string&&has(event.data.by)&&type(event.data.by)==string)'
    closed_valid = '(type(event.data)==map&&has(event.data.schema_version)&&type(event.data.schema_version)==int&&event.data.schema_version==1&&has(event.data.ticket)&&type(event.data.ticket)==string&&has(event.data.created_at)&&type(event.data.created_at)==string)'
    valid = f'({closed}?{closed_valid}:{refresh}?{refresh_valid}:type(event.data)==map&&{common})'
    candidate = f'({refresh}||{repeat}&&event.data.status=="firing"&&(!has(event.data.snoozed)||!event.data.snoozed))'
    noncandidate_reason = f'({repeat}&&has(event.data.snoozed)&&event.data.snoozed?"snoozed":"resolved_notification")'
    source = f'({refresh}?{source_refresh()}:{source_normal()})'
    first_age = milliseconds('duration(settings.defaults.repeat.first_firing_max_age)')
    legacy_start = f'(event.kind=="start"&&{repeat}&&!event.restarted&&src.anchor_ms-src.starts_ms>{first_age})'
    matches = (f'settings.profiles.filter(p,p.match.exists(m,event.data.alertname in m.alertnames&&'
               f'(!has(m.labels)||m.labels.all(k,(k in event.data.labels)&&event.data.labels[k]==m.labels[k]))))')
    selected_existing = 'settings.profiles.filter(p,p.name==data.profile)'
    candidates = f'({d("settings_revision", None)}!=""?{selected_existing}:{matches})'
    selected = f'candidates.map(p,{selected_profile("p", "src", created, repeat)})[0]'
    no_profile_data = data_expr('""', '"skipped"', '"no_profile"', '""', settings_revision="settings_revision", profile='""')
    no_profile = transition(no_profile_data, note='"no_profile"')
    legacy_skip = transition(data_expr('""', '"skipped"', '"legacy"', '""', legacy="true"), note='"legacy"')
    disabled_skip = skip('""', '"disabled"')
    no_profile_skip = skip('""', '"no_profile"')
    no_plan_skip = skip('""', '"no_plan"')
    missing = f'({d("settings_revision", None)}!=""?{disabled_skip}:{no_profile})'
    body = (f'({d("legacy", None)}&&({created}||{candidate})?{legacy_skip}:'
            f'!settings.enabled?{disabled_skip}:'
            f'{d("settings_revision", None)}!=""&&{d("profile", None)}==""?{no_profile_skip}:'
            f'candidates.size()==0?{missing}:{selected})')
    admitted = f'({legacy_start}?{legacy_skip}:{body})'
    noncandidate = skip('""', noncandidate_reason)
    bad = skip('""', '"bad_event"', dec='"rejected"')
    source_inner = binds([("src", source), ("candidates", candidates)], admitted)
    routing = binds([("candidate", candidate)],
                    f'(is_repeat&&!candidate?{noncandidate}:'
                    f'{d("legacy", None)}&&(is_created||candidate)?{legacy_skip}:'
                    f'is_refresh&&!data.plans.exists(k,true)?{no_plan_skip}:{source_inner})')
    return binds([("is_created", created), ("is_repeat", repeat), ("is_refresh", refresh),
                  ("is_closed", closed), ("valid", valid)],
                 f'(is_closed?({valid}?{close_transition()}:{bad}):!valid?{bad}:{routing})')


def registration_targets():
    """EFC-15 registration targets of enrich: always metrics and logs.

    Owner answer E-66 to F-1031 (option (b), P-126): the definition declares
    both query effectors, metrics for metrics_range and metrics_instant items
    and logs for logs_range items, whatever kinds the shipped enrichment.yaml
    uses; a target whose entries evaluate to an empty map is neither written
    nor waited for by the host, so no regeneration is needed when a settings
    change introduces a query kind.
    """
    return ["metrics", "logs"]


def registration_entries(target):
    """EFC-15 entries expression of one target (owner answer E-50, P-69).

    Over the validated, expanded settings (GRL-26: every ${profile.*} already
    substituted) it builds local id <profile>.<item id> -> the template entry
    of every effective query item of the target's kind, base and repeat lists
    together. An item present in both lists with an equal entry is registered
    once; two different entries under one id fail the evaluation in
    transformMapEntry, which disables enrich (EFR-22). The uid of an additional
    datasource of the imported grafana module (E-41) is carried as
    datasource_uid.
    """
    kind_test = 'i.query.kind=="logs_range"' if target == "logs" else 'i.query.kind!="logs_range"'
    sources = "imports.grafana.datasources"
    additional = (f'has(imports.grafana.datasources)&&i.query.datasource in {sources}'
                  f'&&type({sources}[i.query.datasource])==map&&has({sources}[i.query.datasource].uid)')
    fields = {
        "id": '"enrich."+p.name+"."+i.id',
        "kind": q(target),
        "datasource": "i.query.datasource",
        "template": "i.query.template",
    }
    with_uid = dict(fields, datasource_uid=f"{sources}[i.query.datasource].uid")
    entry = f"({additional})?{obj(with_uid)}:{obj(fields)}"
    items = '(p.items+(has(p.repeat)&&has(p.repeat.items)?p.repeat.items:[]))'
    pairs = (f'settings.profiles.map(p,{items}.filter(i,has(i.query)&&{kind_test})'
             f'.map(i,{{"local":p.name+"."+i.id,"entry":{entry}}})).flatten()')
    unique = 'pairs.transformList(n,v,!pairs.slice(0,n).exists(w,w==v),v)'
    return bind("pairs", pairs, f'{unique}.transformMapEntry(n,v,{{v.local:v.entry}})')


def registration_lines():
    return "".join(
        f"  - target: {target}\n    entries: |\n{indent(registration_entries(target), 6)}\n"
        for target in registration_targets()
    )


def emit_definition():
    event = event_transition()
    result = result_transition()
    waiting = waiting_transition()
    document = f'''# Code generated by internal/modules/enrich/gen_definition.py; DO NOT EDIT.
kind: process
name: enrich
initial: open
start:
  - {{subject: aegis.ticket, key: event.data.ticket}}
  - {{subject: aegis.ticket.repeat, key: event.data.ticket}}
signals:
  - {{subject: aegis.ticket, key: event.data.ticket}}
  - {{subject: aegis.ticket.repeat, key: event.data.ticket}}
  - {{subject: aegis.ticket.closed, key: event.data.ticket}}
  - {{subject: aegis.enrich.refresh, key: event.data.ticket}}
targets: [context_alert, compare_past_period, snapshot_active_alerts, ticket_note]
import: [grafana]
settings: {{file: enrichment.yaml, schema: enrichment.schema.json}}
registrations:
{registration_lines()}lifetime: open
idle_timeout: 144h
max_slots: 64
states:
  open: {{}}
  running: {{}}
  capped: {{}}
  closing: {{}}
  closed: {{terminal: true}}
transitions:
  start: &event_transition |
{indent(event, 4)}
  signal: *event_transition
  result: |
{indent(result, 4)}
on_waiting: |
{indent(waiting, 2)}
'''
    return document


def indent(value, spaces):
    prefix = " " * spaces
    return "\n".join(prefix + line if line.strip() else "" for line in value.splitlines())


def main():
    target = ROOT / "procedures" / "processes" / "enrich.yaml"
    target.write_text(emit_definition(), encoding="utf-8")


if __name__ == "__main__":
    main()
