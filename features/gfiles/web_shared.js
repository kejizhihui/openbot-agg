/* ============================================================
   web_shared.js — OpenBot 群文件管理面板 共享组件（统一文件列表渲染）
   由 files.html（群文件查询扫描）与 promote.html（推广转发）共同引用。
   唯一实现：改渲染/徽章/分页只改这里，两页同时生效。
   依赖：页面自行提供 esc()（两者原有 esc 兼容本文件调用）。
   统一列：☑ | # | 类型 | 内容(文件名+标签) | 文件ID | 消息ID | 大小 | 状态 | 对话ID | 操作
   差异只在操作列：files.html action='download'，promote.html action='promote'。
   ============================================================ */
(function (global) {
  'use strict';

  /* ---------- 基础工具（页面若无则补全，不覆盖页面已有实现） ---------- */
  if (typeof global.esc !== 'function') {
    global.esc = function (s) {
      return String(s == null ? '' : s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
    };
  }
  if (typeof global.fmtSize !== 'function') {
    global.fmtSize = function (b) {
      if (!b) return '0 B';
      var u = ['B', 'KB', 'MB', 'GB', 'TB'], i = 0;
      while (b >= 1024 && i < u.length - 1) { b /= 1024; i++; }
      return (b >= 100 ? b.toFixed(0) : b.toFixed(1)) + ' ' + u[i];
    };
  }

  /* ---------- 类型图标 ---------- */
  function typeIcon(mt) {
    if (mt === 'photo') return '🖼️';
    if (mt === 'video') return '🎬';
    if (mt === 'audio') return '🎵';
    if (mt === 'document') return '📁';
    return '#';
  }

  /* ---------- 状态徽章（统一：✅唯一 / 🔁重复×N / ⚠️失效） ----------
     f = { invalid, doc_id, count, ord }
     onDupClick(docId) 可选：点击重复徽章的回调 */
  function statusBadge(f, onDupClick) {
    if (f.invalid) return '<span class="gfx-st bad">⚠️ 失效</span>';
    if (f.doc_id) {
      if (f.count > 1) {
        var cb = typeof onDupClick === 'function'
          ? ' onclick="' + onDupClick + '(' + JSON.stringify(String(f.doc_id)) + ')"'
          : '';
        return '<span class="gfx-st dup"' + cb + ' title="点击查看该文件ID的全部重复条目">🔁 重复 ' + f.count + '</span>';
      }
      return '<span class="gfx-st ok">✅ 唯一</span>';
    }
    return '<span class="gfx-st bad">⚠️ 无ID</span>';
  }

  /* ---------- 关键词高亮 ---------- */
  function markText(text, kw) {
    var t = esc(text);
    if (!kw) return t;
    var safe = kw.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
    var re = new RegExp('(' + safe + ')', 'gi');
    return t.replace(re, '<span class="gfx-kw">$1</span>');
  }

  /* ---------- 统一表格渲染 ----------
     opts: {
       page, pageSize,            // 行号 = (page-1)*pageSize + i + 1
       files: [...],              // 数据行：{media_type, name, hashtag, doc_id, msg_id, size, invalid, count, ord, chat_id}
       sel: Set,                  // 已勾选 msg_id 集合（可选）
       kw: '',                    // 搜索关键词（高亮）
       action: 'download'|'promote',
       onCheck: function(msgId, el),   // 勾选变化回调（必填，聚合联动等由页面处理）
       onAction: function(f, el),      // 操作列按钮回调（必填）
       onDupClick: null,               // 可选：点击重复徽章
       actionText: {dl:'⬇️ 下载', pm:'📤 转发'}  // 操作按钮文案
     }
     返回 HTML 字符串（<tr>...</tr>）。 */
  function renderRows(opts) {
    var files = opts.files || [];
    if (!files.length) {
      return '<tr><td colspan="10" class="gfx-empty">' + esc(opts.emptyText || '没有匹配的文件') + '</td></tr>';
    }
    var base = ((opts.page || 1) - 1) * (opts.pageSize || 20);
    var kw = opts.kw || '';
    var sel = opts.sel || new Set();
    var actLabel = opts.action === 'promote' ? (opts.actionText && opts.actionText.pm) || '📤 转发' : (opts.actionText && opts.actionText.dl) || '⬇️ 下载';
    var actCls = opts.action === 'promote' ? 'pm' : 'dl';
    var out = '';
    for (var i = 0; i < files.length; i++) {
      var f = files[i];
      var inv = !!f.invalid;
      var key = f.msg_id;
      var rowCls = (inv ? 'inv ' : '') + (sel.has(key) ? 'sel ' : '') + ((!inv && f.count > 1) ? 'dup' : '');
      var icon = typeIcon(f.media_type);
      var nameHtml = markText(f.name, kw) + (f.hashtag ? ' <span class="gfx-tag">#' + esc(String(f.hashtag).replace(/^#/, '')) + '</span>' : '');
      out += '<tr class="' + rowCls + '">' +
        '<td class="cbox"><input type="checkbox" data-msg="' + key + '"' + (inv ? ' disabled' : '') + (sel.has(key) ? ' checked' : '') +
          ' onchange="' + esc(opts.onCheckExpr(key)) + '"></td>' +
        '<td class="n">' + (base + i + 1) + '</td>' +
        '<td>' + icon + '</td>' +
        '<td class="fn' + (inv ? ' inv' : '') + '" title="' + esc(f.name || '') + '">' + nameHtml + '</td>' +
        '<td>' + (inv ? '<span class="gfx-noid">—</span>' : '<code>' + esc(f.doc_id || '') + '</code>') + '</td>' +
        '<td><code>' + esc(f.msg_id) + '</code></td>' +
        '<td>' + (inv ? '<span class="gfx-noid">—</span>' : fmtSize(f.size)) + '</td>' +
        '<td>' + statusBadge(f, opts.onDupClick) + '</td>' +
        '<td><code>' + esc(f.chat_id || '') + '</code></td>' +
        '<td><button class="gfx-op ' + actCls + '" id="' + (opts.action === 'download' ? 'dlbtn_' : 'pmbtn_') + key + '"' + (inv ? ' disabled' : '') + ' onclick="' + esc(opts.onActionExpr(key)) + '">' + actLabel + '</button></td>' +
        '</tr>';
    }
    return out;
  }

  /* ---------- 分页条渲染 ----------
     opts: { page, total, pageSize, onPage: 'goPage(3)' 字符串模板 }
     返回 HTML（按钮带 onclick 字符串）。 */
  function renderPager(opts) {
    var total = opts.total || 0;
    var page = opts.page || 1;
    var ps = opts.pageSize || 20;
    var pages = Math.max(1, Math.ceil(total / ps));
    if (pages <= 1) return '<span class="gfx-pinfo">共 ' + total + ' 条</span>';
    var onPage = opts.onPage || 'goPage';
    var prev = page <= 1 ? ' disabled' : '';
    var next = page >= pages ? ' disabled' : '';
    var win = [];
    var start = Math.max(1, page - 2), end = Math.min(pages, page + 2);
    if (start > 1) { win.push(1); if (start > 2) win.push('...'); }
    for (var i = start; i <= end; i++) win.push(i);
    if (end < pages) { if (end < pages - 1) win.push('...'); win.push(pages); }
    var mid = '';
    for (var w = 0; w < win.length; w++) {
      if (win[w] === '...') { mid += '<span class="gfx-ellip">…</span>'; continue; }
      mid += '<button class="gfx-pmini' + (win[w] === page ? ' on' : '') + '" onclick="' + onPage + '(' + win[w] + ')">' + win[w] + '</button>';
    }
    return '<button class="gfx-page" onclick="' + onPage + '(' + (page - 1) + ')"' + prev + '>‹ 上一页</button>' +
      mid +
      '<button class="gfx-page" onclick="' + onPage + '(' + (page + 1) + ')"' + next + '>下一页 ›</button>' +
      '<span class="gfx-pinfo">第 ' + page + '/' + pages + ' 页 · 共 ' + total + ' 条</span>';
  }

  /* ---------- 字段胶囊渲染 ----------
     opts: { fields: ['all','name','doc','msg','tag','chat'], active: Set, onField: 'gfField' } */
  function renderCaps(opts) {
    var map = { all: '全部', name: '文件名', doc: '文件ID', msg: '消息ID', tag: '标签', chat: '对话ID' };
    var out = '<span class="lab">字段：</span>';
    (opts.fields || []).forEach(function (f) {
      out += '<span class="gfx-cap' + (opts.active.has(f) ? ' active' : '') + '" data-f="' + f + '" onclick="' + opts.onField + '(this)">' + map[f] + '</span>';
    });
    return out;
  }

  global.gfx = {
    typeIcon: typeIcon,
    statusBadge: statusBadge,
    markText: markText,
    renderRows: renderRows,
    renderPager: renderPager,
    renderCaps: renderCaps
  };
})(window);
