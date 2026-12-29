/* Foreground-only polling shared by lists and the dashboard. No saved state. */
(function (window, $) {
    'use strict';
    function foreground() {
        var doc = document;
        if (typeof doc.hidden === 'boolean') return !doc.hidden;
        if (typeof doc.webkitHidden === 'boolean') return !doc.webkitHidden;
        if (typeof doc.msHidden === 'boolean') return !doc.msHidden;
        return typeof doc.hasFocus === 'function' && doc.hasFocus();
    }
    function selectable() {
        var selection = window.getSelection && window.getSelection();
        var active = document.activeElement;
        return (selection && !selection.isCollapsed && String(selection).length > 0)
            || (active && ($(active).is('input,textarea,select,[contenteditable="true"]')))
            || $('.modal.show,.modal.in,.list-batch-running').length > 0;
    }
    // npsAutoRefresh(task, container, options): options.compact draws a small
    // icon toggle (title says on or off) instead of the labelled button.
    window.npsAutoRefresh = function (task, container, options) {
        var enabled = true, pending = null, timer = null, stopped = false, dragging = false, failures = 0;
        var compact = !!(options && options.compact);
        var button = compact ? $('<button type="button" class="nps-btn nps-btn-icon nps-auto-refresh hl-autorefresh" aria-pressed="true"></button>') : $('<button type="button" class="btn btn-success btn-xs nps-auto-refresh" aria-pressed="true" style="margin-left:12px;white-space:nowrap;padding:3px 8px;font-size:12px;line-height:1.4"></button>');
        var host = $(container).first();
        if (!host.length) {
            host = $('<div class="nps-refresh-control" style="margin-left:auto;flex-shrink:0"></div>').appendTo($('.wrapper .ibox-title').first());
        }
        host.append(button);
        function eligible() { return !stopped && enabled && foreground() && !dragging && !selectable(); }
        function label() {
            if (compact) {
                var key = enabled ? 'word-autorefreshon' : 'word-autorefreshoff';
                // the title sits on an inner span that fills the button: setLang reaches descendants only
                button.toggleClass('hl-on', enabled).attr('aria-pressed', String(enabled)).empty()
                    .append($('<span class="hl-ar-in"></span>').attr('langtitle', key)
                        .append($('<i aria-hidden="true" class="fa fa-bolt"></i>'))
                        .append($('<span class="sr-only"></span>').attr('langtag', key).text(key)));
                if ($.fn.setLang && window.languages && window.languages.content) $('body').setLang('.nps-auto-refresh');
                return;
            }
            button.toggleClass('btn-success', enabled).toggleClass('btn-default', !enabled)
                .attr('aria-pressed', String(enabled)).empty()
                .append($('<i aria-hidden="true" class="fa"></i>').addClass(enabled ? 'fa-refresh' : 'fa-pause'))
                .append(' ').append($('<span></span>').attr('langtag', enabled ? 'word-autorefresh' : 'word-refreshpaused').text(enabled ? 'Refreshing' : 'Paused'));
            if ($.fn.setLang && window.languages && window.languages.content) $('body').setLang('.nps-auto-refresh');
        }
        function schedule(delay) {
            clearTimeout(timer);
            if (!stopped) timer = setTimeout(tick, delay);
        }
        function tick() {
            if (pending || !eligible()) { schedule(3000); return; }
            var request = task(eligible);
            if (!request || !request.always) { schedule(3000); return; }
            pending = request;
            request.done(function () { failures = 0; }).fail(function (xhr, status) {
                if (status !== 'abort') failures = Math.min(failures + 1, 4);
            }).always(function () { pending = null; schedule(Math.min(30000, 3000 * Math.pow(2, failures))); });
        }
        function visibility() {
            clearTimeout(timer);
            if (!foreground() && pending && pending.abort) pending.abort();
            schedule(foreground() ? 0 : 3000);
        }
        button.on('click', function () {
            enabled = !enabled; label();
            if (!enabled && pending && pending.abort) pending.abort();
            schedule(enabled ? 0 : 3000);
        });
        $(document).on('visibilitychange.npslive webkitvisibilitychange.npslive msvisibilitychange.npslive', visibility)
            .on('mousedown.npslive touchstart.npslive', function () { dragging = true; })
            .on('mouseup.npslive touchend.npslive touchcancel.npslive', function () { dragging = false; });
        $(window).on('focus.npslive blur.npslive', visibility).on('pagehide.npslive', function () {
            stopped = true; clearTimeout(timer); if (pending && pending.abort) pending.abort();
        }).on('pageshow.npslive', function () { if (stopped) { stopped = false; enabled = true; failures = 0; label(); schedule(0); } });
        label(); schedule(3000);
        // now asks for fresh values at once, as when details open
        return { eligible: eligible, now: function () { if (!stopped && enabled) schedule(0); } };
    };
    var dependencies = {
        Speed: ['Speed'], UploadRate: ['UploadRate'], DownloadRate: ['DownloadRate'],
        InletFlow: ['Flow.InletFlow'], ExportFlow: ['Flow.ExportFlow'], DirectFlow: ['Flow.DirectIn', 'Flow.DirectOut'],
        TotalFlow: ['TotalFlow'], ActualFlow: ['ActualFlow'],
        FlowRemain: ['FlowRemain'], TimeRemain: [],
        NowConn: ['NowConn'], IsConnect: ['IsConnect'], 'Client.IsConnect': ['Client.IsConnect'],
        Status: ['Status'], RunStatus: ['RunStatus','Status','WaitingClient','ApplyState','AppliedRevision','ApplyError','Revision'], IsClose: ['IsClose']
    };
    function path(row, field) { return field.split('.').reduce(function (v, key) { return v == null ? undefined : v[key]; }, row); }
    function assign(row, field, value) {
        var keys = field.split('.'), target = row;
        for (var i = 0; i < keys.length - 1; i++) { target = target[keys[i]] || (target[keys[i]] = {}); }
        target[keys[keys.length - 1]] = value;
    }
    // the field helpers, for pages that patch their own rows
    window.npsLivePath = path;
    window.npsLiveAssign = assign;
    window.npsLiveValue = function (field, html) {
        return '<span data-live-field="' + field + '">' + html + '</span>';
    };
    window.npsHistoryHTML = function (events) {
        if (!events || !events.length) return '';
        function timestamp(value) {
            if (!value) return '<span class="client-history-empty">—</span>';
            var parts = /^(\d{4}-\d{2}-\d{2}) (\d{2}:\d{2}:\d{2})$/.exec(value);
            if (!parts) return escapeHtml(value);
            return '<time datetime="' + parts[1] + 'T' + parts[2] + '"><span>' + parts[1] + '</span><span>' + parts[2] + '</span></time>';
        }
        return '<div class="client-history-heading"><strong langtag="word-connectionhistory"></strong><span class="client-history-count">' + events.length
            + '</span></div><div class="client-history-scroll" tabindex="0" role="region" aria-label="上线/离线历史"><table class="client-history-table"><thead><tr><th scope="col">#</th><th scope="col" langtag="word-online"></th><th scope="col" langtag="word-offline"></th></tr></thead><tbody>'
            + events.slice().reverse().map(function (event, index) {
                return '<tr><td class="client-history-index">' + (index + 1) + '</td><td>' + timestamp(event.OnlineTime)
                    + '</td><td>' + timestamp(event.OfflineTime) + '</td></tr>';
            }).join('') + '</tbody></table></div>';
    };
    function npsDuration(sec) {
        sec = Math.max(0, Number(sec) || 0);
        var d = Math.floor(sec / 86400), h = Math.floor(sec % 86400 / 3600), m = Math.floor(sec % 3600 / 60);
        return d ? d + 'd' + h + 'h' : h ? h + 'h' + m + 'm' : m ? m + 'm' + (sec % 60) + 's' : sec + 's';
    }
    // the pipe values that are also client list columns
    window.npsPipeColumns = ['Health', 'Loss', 'QDelay', 'PeerRx', 'Held', 'Idle'];
    window.npsPipeValue = function (p, key) {
        switch (key) {
            case 'Health': return p.Health ? '<span langtag="word-' + 'health-' + escapeHtml(p.Health) + '"></span>' + (p.HealthReason ? ' (' + escapeHtml(p.HealthReason) + ')' : '') : '—';
            case 'Loss': return p.LossPct == null || p.LossPct < 0 ? '—' : p.LossPct + ' %';
            case 'QDelay': return p.QDelayMs ? p.QDelayMs + ' ms' : '—';
            case 'PeerRx': return p.PeerRx == null || p.PeerRx < 0 ? '—' : changeunit(p.PeerRx) + '/s';
            case 'Held': return p.Held ? '<span langtag="word-' + 'held-' + escapeHtml(p.Held) + '"></span>' : '—';
        }
        return npsDuration(p.IdleSec);
    };
    // npsPipeCell is a client list column: the value of each pipe, one a line
    window.npsPipeCell = function (row, key) {
        var pipes = row && row.Link && row.Link.PipeList;
        if (!pipes || !pipes.length) return '—';
        return pipes.map(function (p) { return npsPipeValue(p, key); }).join('<br/>');
    };
    window.npsPipesHTML = function (pipes) {
        if (!pipes || !pipes.length) return '';
        var cells = ['word-carrier', 'word-rtt', 'word-pipeuptime', 'word-pipesent', 'word-pipereceived', 'word-piperate',
            'word-pipehealth', 'word-pipeloss', 'word-pipeqdelay', 'word-pipepeerrx', 'word-pipeheld', 'word-pipeidle'].map(function (k) {
            return '<b langtag="' + k + '"></b>';
        });
        pipes.forEach(function (p) {
            cells.push(escapeHtml(p.Carrier) + (p.Standby ? ' <span class="label label-default" langtag="word-standby"></span>' : ''),
                p.RTTMs ? p.RTTMs + ' ms' : '—', npsDuration(p.UpSec), changeunit(p.Sent || 0), changeunit(p.Received || 0),
                p.Rate ? changeunit(p.Rate) + '/s' : '—');
            npsPipeColumns.forEach(function (key) { cells.push(npsPipeValue(p, key)); });
        });
        return '<div style="overflow-x:auto;margin-top:4px"><div style="display:grid;grid-template-columns:repeat(12,max-content);column-gap:14px;row-gap:2px;white-space:nowrap;line-height:1.4">'
            + cells.map(function (c) { return '<span>' + c + '</span>'; }).join('') + '</div></div><br/>';
    };
    window.initListLive = function (resource, baseURL) {
        var table = $('#table'), serial = 0, cursor = 0;
        // a client's connection details change when it reconnects
        var deps = $.extend({}, dependencies, resource === 'client' ? {
            Version: ['Version', 'CanUpdate'], Mode: ['Mode'], Addr: ['Addr'], LocalAddr: ['LocalAddr'],
            // the pipe columns all read the pipe list
            PipeHealth: ['Link.PipeList'], PipeLoss: ['Link.PipeList'], PipeQDelay: ['Link.PipeList'],
            PipePeerRx: ['Link.PipeList'], PipeHeld: ['Link.PipeList'], PipeIdle: ['Link.PipeList']
        } : {});
        table.on('load-success.bs.table page-change.bs.table search.bs.table sort.bs.table column-switch.bs.table expand-row.bs.table collapse-row.bs.table refresh.bs.table', function () { serial++; });
        function columnFields(field) {
            return resource === 'tunnel' && field === 'ApplyState' ? dependencies.RunStatus : deps[field];
        }
        // A resource may expose more fields than one API item permits.
        function sample(items, global) {
            var batches = [[]];
            items.forEach(function (item) {
                var runtime = resource === 'tunnel' && item.fields.indexOf('RunStatus') >= 0 ? dependencies.RunStatus : [];
                var fields = runtime.concat(item.fields.filter(function (field) { return runtime.indexOf(field) < 0; }));
                for (var offset = 0, index = 0; offset < fields.length; offset += 16, index++) {
                    if (!batches[index]) batches[index] = [];
                    batches[index].push({id:item.id,fields:fields.slice(offset, offset + 16)});
                }
            });
            var result = $.Deferred(), requests = [], merged = {}, traffic, remaining = batches.length;
            batches.forEach(function (batch, index) {
                var request = $.ajax({type:'POST',url:baseURL + '/live/status',dataType:'json',timeout:10000,
                    data:{resource:resource,items:JSON.stringify(batch),global:index === 0 ? global : ''}
                });
                requests.push(request);
                request.done(function (response) {
                    if (response && Array.isArray(response.rows)) response.rows.forEach(function (row) {
                        var entry = merged[row.Id] || (merged[row.Id] = {Id:row.Id});
                        Object.keys(row).forEach(function (field) { entry[field] = row[field]; });
                    });
                    if (response && response.traffic) traffic = response.traffic;
                    if (--remaining === 0) result.resolve({rows:Object.keys(merged).map(function (id) { return merged[id]; }),traffic:traffic});
                }).fail(function (xhr, status) { result.reject(xhr, status); });
            });
            var promise = result.promise();
            promise.abort = function () { requests.forEach(function (request) { if (request.abort) request.abort(); }); };
            return promise;
        }
        // an opened detail shows the row as last fetched: fetch its values now
        table.on('expand-row.bs.table column-switch.bs.table', function () { if (live) live.now(); });
        function rowsOnScreen() {
            var data = table.bootstrapTable('getData'), rows = [];
            table.find('> tbody > tr[data-index]').each(function () {
                if ($(this).is(':visible')) { var index = Number($(this).attr('data-index')); if (data[index]) rows.push({row: data[index], tr: $(this), index: index}); }
            });
            return rows;
        }
        var live = npsAutoRefresh(function (eligible) {
            if (!table.is(':visible')) return null;
            var rows = rowsOnScreen(), columns = table.bootstrapTable('getVisibleColumns').filter(function (column) { return !table.bootstrapTable('getOptions').cardView || column.cardVisible !== false; }), items = [];
            columns.forEach(function (column) {
                if (column.field !== 'TimeRemain' || typeof column.formatter !== 'function') return;
                var header = table.find('> thead > tr').last().children('th').filter(function () { return $(this).attr('data-field') === column.field; });
                rows.forEach(function (entry) {
                    var cell = table.bootstrapTable('getOptions').cardView ? entry.tr.find('.card-view').filter(function () { return $(this).hasClass('card-view-field-' + column.field); }).find('.card-view-value') : (header.length ? entry.tr.children('td').eq(header.index()) : $());
                    var html = column.formatter.call(column, path(entry.row, column.field), entry.row, entry.index, column.field);
                    if (cell.html() !== String(html)) cell.html(html);
                });
            });
            rows.forEach(function (entry) {
                var fields = {};
                columns.forEach(function (column) { (columnFields(column.field) || []).forEach(function (f) { fields[f] = true; }); });
                entry.tr.next('.detail-view').find('[data-live-field]').each(function () { if ($(this).closest('.detail-view').is(':visible')) (columnFields($(this).attr('data-live-field')) || [$(this).attr('data-live-field')]).forEach(function (field) { fields[field] = true; }); });
                entry.tr.next('.detail-view').find('[data-detail-column]').each(function () { (deps[$(this).attr('data-detail-column')] || []).forEach(function (f) { fields[f] = true; }); });
                if (Object.keys(fields).length) items.push({id: entry.row.Id, fields: Object.keys(fields)});
            });
            if (items.length > 200) { var all = items; items = all.slice(cursor, cursor + 200); cursor = (cursor + 200 >= all.length) ? 0 : cursor + 200; }
            var global = resource === 'client' && $('#global_traffic').is(':visible') ? 'In,Out,InBps,OutBps' : '';
            if (!items.length && !global) return null;
            var generation = serial;
            return sample(items, global).done(function (result) {
                if (!eligible() || generation !== serial || !result || !Array.isArray(result.rows)) return;
                result.rows.forEach(function (patch) {
                    var entry = rows.filter(function (e) { return e.row.Id === patch.Id; })[0];
                    if (!entry || !$.contains(document, entry.tr[0])) return;
                    var changed = {};
                    Object.keys(patch).forEach(function (field) { if (field !== 'Id') { changed[field] = JSON.stringify(path(entry.row, field)) !== JSON.stringify(patch[field]); assign(entry.row, field, patch[field]); } });
                    var headers = table.find('> thead > tr').last().children('th');
                    columns.forEach(function (column, index) {
                        if (!columnFields(column.field)) return;
                        if (column.field !== 'TimeRemain' && !(columnFields(column.field) || []).some(function (f) { return changed[f]; })) return;
                        var value = path(entry.row, column.field), html = typeof column.formatter === 'function' ? column.formatter.call(column, value, entry.row, entry.index, column.field) : value;
                        var header = headers.filter(function () { return $(this).attr('data-field') === column.field; });
                        var cell = table.bootstrapTable('getOptions').cardView ? entry.tr.find('.card-view').filter(function () { return $(this).hasClass('card-view-field-' + column.field); }).find('.card-view-value') : (header.length ? entry.tr.children('td').eq(header.index()) : $());
                        if (cell.html() !== String(html)) cell.html(html).addClass('nps-live-changed');
                    });
                    entry.tr.next('.detail-view').find('[data-detail-column]').each(function () {
                        var field = $(this).attr('data-detail-column'), need = deps[field] || [];
                        var column = (table.bootstrapTable('getOptions').columns[0] || []).filter(function (c) { return c.field === field; })[0];
                        if (!column || typeof column.formatter !== 'function' || !(field === 'TimeRemain' || need.some(function (f) { return changed[f]; }))) return;
                        var html = column.formatter.call(column, path(entry.row, field), entry.row, entry.index, field), cell = $(this).children('.detail-column-value');
                        if (cell.html() !== String(html)) cell.html(html).addClass('nps-live-changed');
                    });
                    entry.tr.next('.detail-view').find('[data-live-field]').each(function () {
                        var field = $(this).attr('data-live-field'); if (!Object.prototype.hasOwnProperty.call(patch, field) || !(columnFields(field) || [field]).some(function (f) { return changed[f]; })) return;
                        var value = patch[field], html = resource === 'tunnel' && field === 'RunStatus' && typeof tunnelRuntimeBadge === 'function' ? (tunnelRuntimeBadge(entry.row) || (entry.row.RunStatus ? '运行中' : '已关闭')) : field === 'ConnectionHistory' ? npsHistoryHTML(value) : field === 'Link.PipeList' ? npsPipesHTML(value) : field.indexOf('Flow.') === 0 ? changeunit(value) : escapeHtml(field === 'Link.Pipes' || field === 'Platform' || field === 'InstallID' || field === 'Addr' || field === 'LocalAddr' ? value || '—' : field === 'Link.DatagramDrops' ? value || '0' : value);
                        if ($(this).html() !== html) $(this).html(html).addClass('nps-live-changed');
                    });
                });
                if (result.traffic && typeof showGlobalTraffic === 'function') showGlobalTraffic({in: result.traffic.In, out: result.traffic.Out, inBps: result.traffic.InBps, outBps: result.traffic.OutBps, limit: Number($('#global_traffic').data('limit')) || 0});
                if ($.fn.setLang) $('body').setLang('.nps-live-changed');
                $('.nps-live-changed').removeClass('nps-live-changed');
            });
        });
    };
})(window, jQuery);
