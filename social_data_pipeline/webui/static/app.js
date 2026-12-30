// The web UI's own script, and all of it but theme.js (which runs before the page is drawn; no inline script, no eval: the content policy allows neither). htmx's own settings are in the meta tag htmx-config. What it keeps per browser is in localStorage, and the Chat window's unsent questions per browser tab in sessionStorage, each access wrapped: without them the page works and forgets.

// htmx sends the session's form token (from the page's meta tag) with every request that is not a GET.
document.addEventListener("htmx:configRequest", function (event) {
  var meta = document.querySelector('meta[name="sdp-form-token"]');
  if (meta && event.detail.verb !== "get") {
    event.detail.headers["X-SDP-Form-Token"] = meta.getAttribute("content");
  }
});

// Neighbouring tool calls and results of the Chat window's conversation (the rows details.tool that are children of .cw .chat, with nothing else between them) are folded into one closed line, details.tool.fold: "4 steps" (its tool calls; results are not counted), with the red dot and "1 error" when a result in it is one. It opens to the rows as they are. Rows that a later part of the events brings beside a fold (htmx puts them where #chat-next was, right after it) join it, and it stays open or closed as the user left it. Results without a call (a view that starts between them) stay as they are. This runs before the scroller's own listeners below, so that the view is kept at the bottom of what is folded.
(function () {
  function line(fold) {
    var steps = fold.querySelectorAll(".call").length;
    var errors = fold.querySelectorAll(".result.bad").length;
    var summary = fold.firstElementChild;
    summary.querySelector(".nm").textContent = steps === 1 ? "1 step" : steps + " steps";
    summary.querySelector(".dot").hidden = errors === 0;
    summary.querySelector(".errors").textContent = errors === 0 ? "" : errors === 1 ? "1 error" : errors + " errors";
  }

  function newFold(call) {
    var fold = document.createElement("details");
    fold.className = "tool fold";
    var summary = document.createElement("summary");
    ["gl", "nm", "dot bad", "errors"].forEach(function (name) {
      var part = document.createElement("span");
      part.className = name;
      summary.appendChild(part);
    });
    var glyph = summary.querySelector(".gl");
    glyph.setAttribute("aria-hidden", "true");
    glyph.textContent = call.querySelector(".gl").textContent;
    fold.appendChild(summary);
    return fold;
  }

  // `run`: neighbours, all of them details.tool; a fold among them is the first.
  function foldRun(run) {
    var fold = run.length && run[0].matches(".fold") ? run.shift() : null;
    var call = run.find(function (row) {
      return row.matches(".call");
    });
    if (!run.length || (!fold && !call)) {
      return;
    }
    if (!fold) {
      fold = newFold(call);
      run[0].before(fold);
    }
    run.forEach(function (row) {
      fold.appendChild(row);
    });
    line(fold);
  }

  function foldAll() {
    var chat = document.querySelector(".cw .chat");
    var run = [];
    Array.from(chat ? chat.children : []).forEach(function (part) {
      if (part.matches("details.tool")) {
        run.push(part);
      } else {
        foldRun(run);
        run = [];
      }
    });
    foldRun(run);
  }

  foldAll();
  document.addEventListener("htmx:afterSwap", foldAll);
})();

// The Chat window's scroller (.cw .convo: the conversation and, after it, the answer box) opens scrolled to its bottom, so the newest event and the answer box are in view, and follows new events (an htmx swap inside it, an image that loads) only while the view is at the bottom (within 40 px), so that scrolling up to read is not interrupted. While it is not drawn at all (beside a document: the tab Details, or the column hidden) it keeps what it did last. Nothing is focused.
(function () {
  var NEAR = 40;
  var follow = true;

  function scrollerOf() {
    return document.querySelector(".cw .convo");
  }

  function atBottom(scroller) {
    return scroller.scrollHeight - scroller.scrollTop - scroller.clientHeight <= NEAR;
  }

  function keepAtBottom() {
    var scroller = scrollerOf();
    if (scroller && follow) {
      scroller.scrollTop = scroller.scrollHeight;
    }
  }

  document.addEventListener("DOMContentLoaded", function () {
    var scroller = scrollerOf();
    if (!scroller) {
      return;
    }
    scroller.scrollTop = scroller.scrollHeight;
    scroller.addEventListener("scroll", function () {
      follow = atBottom(scroller);
    }, { passive: true });
    // In the right column, beside a document, the scroller can be out of view (the tab Details, the column hidden): shown again, it is where it was, at its bottom when it followed.
    if (scroller.closest(".chatcol") && window.ResizeObserver) {
      new ResizeObserver(keepAtBottom).observe(scroller);
    }
  });

  document.addEventListener("htmx:beforeSwap", function (event) {
    var scroller = scrollerOf();
    if (scroller && scroller.clientHeight && event.detail.target && scroller.contains(event.detail.target)) {
      follow = atBottom(scroller);
    }
  });
  document.addEventListener("htmx:afterSwap", keepAtBottom);
  document.addEventListener("htmx:afterSettle", keepAtBottom);
  // An image of the conversation that loads after the page or a swap makes it taller: follow it while at the bottom (load does not bubble, so it is caught on its way down).
  document.addEventListener("load", function (event) {
    var scroller = scrollerOf();
    if (scroller && event.target && event.target.tagName === "IMG" && scroller.contains(event.target)) {
      keepAtBottom();
    }
  }, true);
})();

// A run's output view that starts from the log's end (.output-view[data-from-end]) is kept scrolled to its bottom as output arrives (a piece in the place of .output-next, or Docker's tail in the place of all of it) while it is at its bottom (within 40 px, judged before the swap): once the user has scrolled up it is left alone, until it is scrolled back down. The box grows with its first piece, after the browser has gone to #output-title, so it is then brought into the window, once, unless the user has scrolled the page (.main) by then: it is neither at its top nor where the address's #output-title put it.
(function () {
  var NEAR = 40;
  var brought = false;
  // What was found before the swap under way: whether the view was at its bottom, and whether the page was where the browser put it.
  var follow = false;
  var untouched = false;

  function viewOf(target) {
    return target instanceof Element ? target.closest(".output-view[data-from-end]") : null;
  }

  function unscrolled(page) {
    if (page.scrollTop === 0) {
      return true;
    }
    var title = document.getElementById("output-title");
    var atTitle = Math.abs(title.getBoundingClientRect().top - page.getBoundingClientRect().top) <= 2;
    var atEnd = page.scrollHeight - page.scrollTop - page.clientHeight <= 2;
    return window.location.hash === "#output-title" && (atTitle || atEnd);
  }

  document.addEventListener("htmx:beforeSwap", function (event) {
    var view = viewOf(event.detail.target);
    if (view) {
      follow = view.scrollHeight - view.scrollTop - view.clientHeight <= NEAR;
      untouched = unscrolled(view.closest(".main"));
    }
  });
  document.addEventListener("htmx:afterSwap", function (event) {
    var view = viewOf(event.target);
    if (!view) {
      return;
    }
    if (follow) {
      view.scrollTop = view.scrollHeight;
    }
    if (!brought && view.querySelector(".output-piece")) {
      brought = true;
      if (untouched) {
        view.scrollIntoView({ block: "nearest" });
      }
    }
  });
})();

// The browser's storage, wrapped: a private window or blocked site data makes every read null and every write a no-op.
var sdpStore = {
  get: function (key) {
    try {
      return window.localStorage.getItem(key);
    } catch (error) {
      return null;
    }
  },
  set: function (key, value) {
    try {
      window.localStorage.setItem(key, value);
    } catch (error) {
      // Not kept: the open page still shows the change.
    }
  },
  remove: function (key) {
    try {
      window.localStorage.removeItem(key);
    } catch (error) {
      // Not forgotten: the open page still shows the change.
    }
  }
};

// The browser tab's storage (sessionStorage), wrapped the same way: without it every read is null, every write a no-op and the list of keys empty, and the page forgets.
var sdpTabStore = {
  get: function (key) {
    try {
      return window.sessionStorage.getItem(key);
    } catch (error) {
      return null;
    }
  },
  set: function (key, value) {
    try {
      window.sessionStorage.setItem(key, value);
    } catch (error) {
      // Not kept: the open page still shows the text.
    }
  },
  remove: function (key) {
    try {
      window.sessionStorage.removeItem(key);
    } catch (error) {
      // Not forgotten: nothing else can read it.
    }
  },
  keys: function () {
    var names = [];
    try {
      for (var index = 0; index < window.sessionStorage.length; index += 1) {
        names.push(window.sessionStorage.key(index));
      }
    } catch (error) {
      return [];
    }
    return names;
  }
};

// The settings box of the top bar (_settings.html): the gear opens it and puts the focus on its first field; Escape closes it and gives the focus back to the gear; a click outside it closes it. Each field writes its key (data-setting) as soon as it changes; the theme is drawn at once (window.sdpLook, from theme.js).
(function () {
  document.addEventListener("DOMContentLoaded", function () {
    var button = document.getElementById("settings-button");
    var box = document.getElementById("settings-box");
    if (!button || !box) {
      return;
    }

    function show(open, focusGear) {
      box.hidden = !open;
      button.setAttribute("aria-expanded", open ? "true" : "false");
      if (open) {
        var first = box.querySelector("select, input, button");
        if (first) {
          first.focus();
        }
      } else if (focusGear) {
        button.focus();
      }
    }

    var fields = box.querySelectorAll("[data-setting]");
    Array.prototype.forEach.call(fields, function (field) {
      var key = field.getAttribute("data-setting");
      var kept = key === "sdp.theme" && window.sdpLook ? window.sdpLook.theme() : sdpStore.get(key);
      var known = Array.prototype.some.call(field.options, function (option) {
        return option.value === kept;
      });
      if (known) {
        field.value = kept;
      }
      field.addEventListener("change", function () {
        sdpStore.set(key, field.value);
        if (key === "sdp.theme" && window.sdpLook) {
          window.sdpLook.setTheme(field.value);
        }
      });
    });

    button.addEventListener("click", function () {
      show(box.hidden, false);
    });
    box.addEventListener("keydown", function (event) {
      if (event.key === "Escape") {
        event.preventDefault();
        show(false, true);
      }
    });
    button.addEventListener("keydown", function (event) {
      if (event.key === "Escape" && !box.hidden) {
        show(false, true);
      }
    });
    document.addEventListener("click", function (event) {
      if (!box.hidden && !box.contains(event.target) && !button.contains(event.target)) {
        show(false, false);
      }
    });
  });
})();

// The Queue's floating window (queue.html's dialog#job-panel): a click on a button with data-panel ("SQL · EXPLAIN"), or anywhere on a row tr.job[data-panel] but a link, a button, a field or a form and with no text selected (a click that ends a selection to copy is not a request), loads the job's body (GET of the data-panel address, htmx) into the window and opens it as a modal dialog. Escape (the dialog's own cancel), its Close button (data-close) and a click on the backdrop (a click whose target is the dialog itself: its content sits in .jpanel-in) close it; closing empties it, so that the ids of its action areas (pact-, pexp-, preview) never linger beside the list, and gives the focus back to the row's button. While it is open the list that asks for itself (the running list, .qlist with hx-trigger) does not: a fresh list could drop the row whose action area the window's answer also updates (out of band, and htmx logs an error for a missing target). Each answer of that list asks again 5 seconds after it arrived (load delay:5s), so a request held off ends the chain: the list held is asked once more when the window closes, and its answer starts the chain again.
(function () {
  var NOT_A_ROW_CLICK = "a, button, input, label, select, textarea, summary, form";
  var giveBack = null;
  var held = null;

  function parts() {
    var box = document.getElementById("job-panel");
    var body = document.getElementById("job-panel-body");
    return box && body && typeof box.showModal === "function" ? { box: box, body: body } : null;
  }

  function say(body, text) {
    var line = document.createElement("p");
    line.className = "muted";
    line.textContent = text;
    body.replaceChildren(line);
  }

  function open(address, back) {
    var found = parts();
    if (!found || !window.htmx || !address) {
      return;
    }
    giveBack = back;
    say(found.body, "Loading…");
    if (!found.box.open) {
      found.box.showModal();
    }
    window.htmx.ajax("GET", address, { target: "#job-panel-body", swap: "innerHTML" });
  }

  document.addEventListener("click", function (event) {
    var clicked = event.target;
    if (!(clicked instanceof Element)) {
      return;
    }
    var button = clicked.closest("button[data-panel]");
    if (button) {
      event.preventDefault();
      open(button.getAttribute("data-panel"), button);
      return;
    }
    var row = clicked.closest("tr.job[data-panel]");
    if (!row || clicked.closest(NOT_A_ROW_CLICK)) {
      return;
    }
    var selection = window.getSelection();
    if (selection && selection.toString() !== "") {
      return;
    }
    open(row.getAttribute("data-panel"), row.querySelector("button[data-panel]"));
  });

  document.addEventListener("DOMContentLoaded", function () {
    var found = parts();
    if (!found) {
      return;
    }
    found.box.addEventListener("click", function (event) {
      if (event.target === found.box || (event.target instanceof Element && event.target.closest("[data-close]"))) {
        found.box.close();
      }
    });
    found.box.addEventListener("close", function () {
      found.body.replaceChildren();
      var back = giveBack;
      giveBack = null;
      if (back && back.isConnected) {
        back.focus();
      }
      var list = held;
      held = null;
      if (list && list.isConnected && window.htmx) {
        window.htmx.ajax("GET", list.getAttribute("hx-get"), { source: list, target: list, swap: "outerHTML" });
      }
    });
  });

  // A body that arrives after the window was closed is not drawn; one that cannot be had is said.
  document.addEventListener("htmx:beforeSwap", function (event) {
    var found = parts();
    if (found && event.detail.target === found.body && !found.box.open) {
      event.detail.shouldSwap = false;
    }
  });
  ["htmx:responseError", "htmx:sendError"].forEach(function (name) {
    document.addEventListener(name, function (event) {
      var found = parts();
      if (found && found.box.open && event.detail.target === found.body) {
        say(found.body, "The job could not be loaded. Close this window and try again.");
      }
    });
  });

  document.addEventListener("htmx:beforeRequest", function (event) {
    var found = parts();
    var asking = event.detail.elt;
    if (found && found.box.open && asking instanceof Element && asking.matches(".qlist[hx-trigger][hx-get]")) {
      event.preventDefault();
      held = asking;
    }
  });
})();

// The Chat window's answer box (.cw form.send textarea): Enter sends the question through the form's own submission (requestSubmit: the browser's checks of the field and every check of the server stay), Shift+Enter makes a new line, an Enter that ends an input method's composition (isComposing, or keyCode 229 in browsers that report it so) does nothing, and a box holding only blanks sends nothing. A form already sent is not sent again by a second Enter.
(function () {
  document.addEventListener("keydown", function (event) {
    var box = event.target;
    if (event.key !== "Enter" || event.shiftKey || !box || box.tagName !== "TEXTAREA" || !box.matches(".cw form.send textarea")) {
      return;
    }
    if (event.isComposing || event.keyCode === 229) {
      return;
    }
    event.preventDefault();
    var form = box.form;
    if (!form || form.dataset.sending === "1" || box.value.trim() === "") {
      return;
    }
    if (form.requestSubmit) {
      form.requestSubmit();
    } else if (form.reportValidity()) {
      form.dataset.sending = "1";
      form.submit();
    }
  });
  // A page brought back from the browser's history may still carry the mark of the form it sent.
  window.addEventListener("pageshow", function () {
    Array.prototype.forEach.call(document.querySelectorAll(".cw form.send"), function (form) {
      delete form.dataset.sending;
    });
  });
  document.addEventListener("submit", function (event) {
    var form = event.target;
    if (form && form.matches && form.matches(".cw form.send")) {
      if (form.dataset.sending === "1") {
        event.preventDefault();
        return;
      }
      form.dataset.sending = "1";
    }
  });
})();

// The Chat window's unsent question (.cw form#chat-send textarea) is kept in this browser tab (sessionStorage, sdp.draft.<chat id>, the id read from the form's action /chat/<id>/send and taken only in the runner's form) while it is typed, so that another window, Stop (a form whose answer reloads the page) or a reload does not lose it; an empty box forgets it. On load an empty box takes it back, the cursor at its end and nothing focused; a question the server drew into the box (a refused one) wins and is kept instead. Sending the form forgets the chat's draft; logging out (form.logout) forgets every chat's.
(function () {
  var PREFIX = "sdp.draft.";
  var ACTION = /^\/chat\/(c_[0-9a-f]{12})\/send$/;

  function keyOf(form) {
    var match = form ? ACTION.exec(form.getAttribute("action") || "") : null;
    return match ? PREFIX + match[1] : null;
  }

  function boxOf(target) {
    return target && target.matches && target.matches(".cw form#chat-send textarea") ? target : null;
  }

  function keep(box) {
    var key = keyOf(box.form);
    if (!key) {
      return;
    }
    if (box.value === "") {
      sdpTabStore.remove(key);
    } else {
      sdpTabStore.set(key, box.value);
    }
  }

  document.addEventListener("input", function (event) {
    var box = boxOf(event.target);
    if (box) {
      keep(box);
    }
  });

  document.addEventListener("DOMContentLoaded", function () {
    var box = document.querySelector(".cw form#chat-send textarea");
    var key = box ? keyOf(box.form) : null;
    if (!key) {
      return;
    }
    if (box.value !== "") {
      keep(box);
      return;
    }
    var kept = sdpTabStore.get(key);
    if (kept) {
      box.value = kept;
      box.setSelectionRange(box.value.length, box.value.length);
    }
  });

  document.addEventListener("submit", function (event) {
    var form = event.target;
    if (!form || !form.matches) {
      return;
    }
    if (form.matches(".cw form#chat-send")) {
      var key = keyOf(form);
      if (key) {
        sdpTabStore.remove(key);
      }
    } else if (form.matches("form.logout")) {
      sdpTabStore.keys().forEach(function (name) {
        if (name && name.indexOf(PREFIX) === 0) {
          sdpTabStore.remove(name);
        }
      });
    }
  });
})();

// The chat's title in "This chat" (form.chat-title-form, its own form: Enter in its one text field submits it natively, never the send form). The form carries the class "changed" while the field differs from the saved title (data-saved), which with the field's focus shows the Save button (chat.css); Escape puts the saved title back, takes the class away and leaves the field. A generated title that comes while the page is open replaces the saved title, and the field's text when untouched (takeTitle).
(function () {
  function fieldOf(target) {
    return target && target.matches && target.matches(".cw form.chat-title-form input[name=title]") ? target : null;
  }

  // The saved title as the field shows it: a text field drops line breaks from its value.
  function saved(field) {
    return (field.getAttribute("data-saved") || "").replace(/[\r\n]/g, "");
  }

  function mark(field) {
    var form = field.form;
    if (form) {
      form.classList.toggle("changed", field.value !== saved(field));
    }
  }

  document.addEventListener("input", function (event) {
    var field = fieldOf(event.target);
    if (field) {
      mark(field);
    }
  });
  document.addEventListener("keydown", function (event) {
    var field = fieldOf(event.target);
    if (field && event.key === "Escape" && !event.isComposing) {
      event.preventDefault();
      field.value = saved(field);
      mark(field);
      field.blur();
    }
  });
  document.addEventListener("DOMContentLoaded", function () {
    Array.prototype.forEach.call(document.querySelectorAll(".cw form.chat-title-form input[name=title]"), mark);
  });

  // A generated title that came while the page is open: an events part replaces span#chat-title-next out of band, its data-title written as the field's data-saved is. It is copied into the field and its saved title only while the field has no focus and holds its saved title (nothing typed is lost); either way it is taken once, so a later swap does not bring it back. The chat list's label is replaced by htmx itself.
  function takeTitle() {
    var next = document.getElementById("chat-title-next");
    if (!next || !next.hasAttribute("data-title")) {
      return;
    }
    var title = next.getAttribute("data-title");
    next.removeAttribute("data-title");
    var field = document.querySelector(".cw form.chat-title-form input[name=title]");
    if (!field || document.activeElement === field || field.value !== saved(field)) {
      return;
    }
    field.setAttribute("data-saved", title);
    field.value = saved(field);
    mark(field);
  }

  document.addEventListener("htmx:oobAfterSwap", takeTitle);
  document.addEventListener("htmx:afterSwap", takeTitle);
})();

// The Chat window's side columns (chat.html). Each can be hidden by its Hide button and shown again by its handle over a top corner of the conversation (the right column, "This chat", or "Chat" beside a document: data-chat-panel, kept as sdp.chatPanel; the left column, the chats: data-chat-left, kept as sdp.chatLeft; the grid then drops the column, and theme.js draws the kept state on the root before the page shows). Each can be resized by its inner edge (div.col-edge, a focusable separator): a drag with a mouse, a pen or a finger (pointer capture on the edge, the width drawn live, no text selected meanwhile: the root's class col-dragging) or the arrow keys (16 px a press: right widens the left column, left widens the right one; Home and End go to the narrowest and the widest) change the width, kept as sdp.chatLeftWidth / sdp.chatRightWidth when the drag ends or the key changed it; a double-click forgets it and gives the column its default width again (the one its edge has in the page, aria-valuenow). A change is clamped to the column's range and, as far as that range allows, so that the conversation keeps 400 px of the window's width beside the columns shown; a width kept earlier is not rewritten when the window shrinks (the grid's flexible middle gives way). Above 1150 px only: below, chat.css stacks the columns and hides the edges and the left column's controls. The widths reach the page only through window.sdpLook (theme.js), which sets them in the root's style object. The sandbox's facts (details.sandbox) stay open or closed as last left (sdp.sandboxOpen), and so does the left column's data in reach (details.reach-box, sdp.reachOpen), which is open unless this browser closed it last. Once a new end of a turn has come into the conversation, the turn totals are asked again (the event sdp-turn-ended on the body, which their part listens for).
(function () {
  var MIDDLE = 400;
  var STEP = 16;
  var root = document.documentElement;
  // Per column: the attribute of its two buttons, the root's dataset name for its hidden state, its storage key, and which edge of the window it lies on (the left edge's drag to the right widens it).
  var SIDES = {
    left: { attribute: "data-chat-left", state: "chatLeft", key: "sdp.chatLeft", grow: 1, other: "right" },
    right: { attribute: "data-chat-panel", state: "chatPanel", key: "sdp.chatPanel", grow: -1, other: "left" }
  };

  function hidden(side) {
    return root.dataset[SIDES[side].state] === "closed";
  }

  function drawHidden(side, closed) {
    if (window.sdpLook) {
      if (side === "left") {
        window.sdpLook.setLeft(closed);
      } else {
        window.sdpLook.setPanel(closed);
      }
    }
    Array.prototype.forEach.call(document.querySelectorAll(".cw [" + SIDES[side].attribute + "]"), function (button) {
      button.setAttribute("aria-expanded", closed ? "false" : "true");
    });
  }

  function widthOf(side) {
    return window.sdpLook ? window.sdpLook.column(side).width : null;
  }

  // The widest the column may be now: its own maximum, less what the conversation needs beside the other column (when shown), never under its minimum.
  function clamp(side, wanted) {
    var column = window.sdpLook.column(side);
    var grid = document.querySelector(".cw");
    var most = column.max;
    if (grid) {
      var other = hidden(SIDES[side].other) ? 0 : widthOf(SIDES[side].other);
      most = Math.min(most, grid.clientWidth - MIDDLE - other);
    }
    return Math.max(column.min, Math.min(Math.round(wanted), most));
  }

  function drawWidth(side, edge, width) {
    window.sdpLook.setWidth(side, width);
    edge.setAttribute("aria-valuenow", String(widthOf(side)));
  }

  function keep(side) {
    var column = window.sdpLook.column(side);
    sdpStore.set(column.key, String(column.width));
  }

  function watchEdge(edge) {
    var side = edge.classList.contains("edge-left") ? "left" : "right";
    var grow = SIDES[side].grow;
    var drag = null;
    window.sdpLook.setStandard(side, Number(edge.getAttribute("aria-valuenow")));
    edge.setAttribute("aria-valuenow", String(widthOf(side)));

    function end(event) {
      if (!drag || event.pointerId !== drag.pointer) {
        return;
      }
      var moved = widthOf(side) !== drag.width;
      drag = null;
      root.classList.remove("col-dragging");
      if (moved) {
        keep(side);
      }
    }

    edge.addEventListener("pointerdown", function (event) {
      if (event.pointerType === "mouse" && event.button !== 0) {
        return;
      }
      event.preventDefault();
      drag = { pointer: event.pointerId, x: event.clientX, width: widthOf(side) };
      edge.setPointerCapture(event.pointerId);
      root.classList.add("col-dragging");
    });
    edge.addEventListener("pointermove", function (event) {
      if (drag && event.pointerId === drag.pointer) {
        drawWidth(side, edge, clamp(side, drag.width + grow * (event.clientX - drag.x)));
      }
    });
    edge.addEventListener("pointerup", end);
    edge.addEventListener("pointercancel", end);
    edge.addEventListener("lostpointercapture", end);
    edge.addEventListener("dblclick", function () {
      drawWidth(side, edge, null);
      sdpStore.remove(window.sdpLook.column(side).key);
    });
    edge.addEventListener("keydown", function (event) {
      var column = window.sdpLook.column(side);
      var wanted;
      if (event.key === "ArrowRight") {
        wanted = column.width + grow * STEP;
      } else if (event.key === "ArrowLeft") {
        wanted = column.width - grow * STEP;
      } else if (event.key === "Home") {
        wanted = column.min;
      } else if (event.key === "End") {
        wanted = column.max;
      } else {
        return;
      }
      event.preventDefault();
      var width = clamp(side, wanted);
      if (width !== column.width) {
        drawWidth(side, edge, width);
        keep(side);
      }
    });
  }

  function ends() {
    return document.querySelectorAll(".cw .chat .chat-end").length;
  }

  var seen = 0;

  document.addEventListener("DOMContentLoaded", function () {
    Object.keys(SIDES).forEach(function (side) {
      var attribute = SIDES[side].attribute;
      drawHidden(side, hidden(side));
      Array.prototype.forEach.call(document.querySelectorAll(".cw [" + attribute + "]"), function (button) {
        button.addEventListener("click", function () {
          var closed = button.getAttribute(attribute) === "close";
          sdpStore.set(SIDES[side].key, closed ? "closed" : "open");
          drawHidden(side, closed);
          var other = document.querySelector(".cw [" + attribute + '="' + (closed ? "open" : "close") + '"]');
          if (other) {
            other.focus();
          }
        });
      });
    });
    if (window.sdpLook) {
      Array.prototype.forEach.call(document.querySelectorAll(".cw .col-edge"), watchEdge);
    }
    var facts = document.querySelector(".cw details.sandbox");
    if (facts) {
      facts.open = sdpStore.get("sdp.sandboxOpen") === "1";
      facts.addEventListener("toggle", function () {
        sdpStore.set("sdp.sandboxOpen", facts.open ? "1" : "0");
      });
    }
    var reachBox = document.querySelector(".cw details.reach-box");
    if (reachBox) {
      reachBox.open = sdpStore.get("sdp.reachOpen") !== "0";
      reachBox.addEventListener("toggle", function () {
        sdpStore.set("sdp.reachOpen", reachBox.open ? "1" : "0");
      });
    }
    seen = ends();
  });

  document.addEventListener("htmx:afterSettle", function () {
    var now = ends();
    if (now > seen) {
      seen = now;
      document.body.dispatchEvent(new CustomEvent("sdp-turn-ended"));
    }
  });
})();

// The Chat window's data in reach (#chat-reach) is kept in this browser (localStorage, the block as `/chat/reach` answered it; the key's version changes with the markup of _chat_reach.html) and read again only by its refresh icon. A kept block takes the placeholder's place while this script runs, before htmx starts (at DOMContentLoaded), so the placeholder's own request is never sent; with none kept, or without storage, the placeholder asks once. An answer is drawn here instead of by htmx: one that is no failure of the whole block (data-failed) is kept, and such a failure leaves the kept block with "Refresh failed" under it. Logging out forgets the block.
(function () {
  var KEY = "sdp.reach.v1";

  function parse(text) {
    var holder = document.createElement("template");
    holder.innerHTML = text || "";
    return holder.content.querySelector("#chat-reach");
  }

  function draw(block) {
    document.getElementById("chat-reach").replaceWith(block);
    document.querySelector(".cw .reach-refresh").title = "Read " + block.getAttribute("data-read") + ". Click to read again.";
  }

  function markFailed(block) {
    if (!block.querySelector(".reach-failed")) {
      var line = document.createElement("span");
      line.className = "row small muted reach-failed";
      line.textContent = "Refresh failed";
      block.appendChild(line);
    }
  }

  var stored = document.getElementById("chat-reach") ? parse(sdpStore.get(KEY)) : null;
  if (stored) {
    draw(stored);
  }

  document.addEventListener("htmx:beforeSwap", function (event) {
    if (!event.detail.shouldSwap || event.detail.target.id !== "chat-reach") {
      return;
    }
    event.detail.shouldSwap = false;
    var block = parse(event.detail.serverResponse);
    if (block.hasAttribute("data-failed")) {
      var kept = parse(sdpStore.get(KEY));
      if (kept) {
        markFailed(kept);
        block = kept;
      }
    } else {
      sdpStore.set(KEY, event.detail.serverResponse);
    }
    draw(block);
  });

  document.addEventListener("submit", function (event) {
    if (event.target.matches("form.logout")) {
      sdpStore.remove(KEY);
    }
  });
})();

// A chat opens on its own saved model. Only an explicit change updates both this page's next turn and the browser preference. A disconnected choice must not turn into a different (possibly paid) one.
document.addEventListener("DOMContentLoaded", function () {
  var box = document.getElementById("agent-settings");
  if (!box) return;
  var multiple = box.dataset.backend === "agents";
  var offered = box.dataset.models.split(" ").filter(Boolean);
  var send = document.querySelector("#chat-send input[name=model]");
  var preferred = sdpStore.get("sdp.defaultModel") || box.dataset.default;
  var selected = send ? send.value : preferred;
  var warning = document.getElementById("model-warning");
  var trigger = document.querySelector(".configure-agent");
  var choosingNew = false;
  var resume = location.hash.match(/^#agent-(pi|claude|settings)$/);

  function agent(model) {
    return model && model.indexOf(":") === -1 ? "claude" : "pi";
  }

  function apply() {
    document.querySelectorAll("input.default-model").forEach(function (input) {
      input.value = offered.includes(preferred) ? preferred : "";
    });
    if (send) send.value = selected;
    if (multiple) {
      warning.hidden = offered.includes(selected);
      document.querySelectorAll("[data-agent-name]").forEach(function (name) {
        name.textContent = !selected ? "Not selected" : agent(selected) === "pi" ? "Pi" : "Claude Code";
      });
    }
  }
  apply();
  document.addEventListener("submit", function (event) {
    var form = event.target;
    if (!multiple || !form.matches("#chat-send, form[action='/chat/new']")) return;
    if (!offered.includes(form.elements.model.value)) {
      event.preventDefault();
      event.stopImmediatePropagation();
      warning.hidden = false;
      choosingNew = form.action.endsWith("/chat/new");
      if (choosingNew) {
        box.querySelectorAll("select[data-model]").forEach(function (picker) { picker.value = ""; });
      }
      if (!box.matches(":popover-open")) trigger.click();
    }
  }, true);

  box.addEventListener("htmx:afterSwap", function (event) {
    if (event.detail.target.id !== "settings-deployment") return;
    var active = resume && resume[1] !== "settings" ? resume[1] : agent(selected);
    if (box.dataset.backend === "claude-code") active = "claude";
    if (box.dataset.backend === "openai-compatible") active = "pi";
    box.querySelector("#" + active).checked = true;
    box.querySelectorAll("select[data-model]").forEach(function (picker) {
      var tab = picker.dataset.model;
      if (!multiple && box.dataset.backend) {
        picker.replaceChildren();
        if (tab === "claude" && box.dataset.backend === "claude-code") {
          picker.add(new Option("Backend default", ""));
          offered.forEach(function (model) { picker.add(new Option(model, model)); });
        } else if (tab === "pi" && box.dataset.backend === "openai-compatible") {
          picker.add(new Option(box.dataset.default, box.dataset.default));
          picker.disabled = true;
        }
      }
      var model = tab === agent(selected) ? selected : sdpStore.get("sdp.defaultModel." + tab);
      // Resuming a login on a different tab must not make its remembered model look selected for this chat.
      if (multiple && (choosingNew || (tab === active && tab !== agent(selected)))) model = "";
      picker.value = model || "";
      if (picker.selectedIndex < 0) picker.selectedIndex = 0;
      if (multiple && picker.options.length === 1) {
        picker.options[0].text = "No connection";
        picker.disabled = true;
      }
    });
  });
  box.addEventListener("change", function (event) {
    var field = event.target;
    if (field.id === "setting-auto-title") {
      field.form.elements.value.value = field.checked ? "on" : "off";
      field.form.requestSubmit();
    } else if (field.matches("[name=agent], select[data-model]")) {
      var tab = box.querySelector("[name=agent]:checked").value;
      var picker = box.querySelector('select[data-model="' + tab + '"]');
      if (!multiple && field.name === "agent") return;
      choosingNew = false;
      selected = preferred = picker.value;
      if (selected || !multiple) {
        sdpStore.set("sdp.defaultModel", selected);
        sdpStore.set("sdp.defaultModel." + tab, selected);
      }
      apply();
    }
  });
  box.addEventListener("click", function (event) {
    var button = event.target.closest("button[aria-controls]");
    if (!button) return;
    var fields = document.getElementById(button.getAttribute("aria-controls"));
    fields.hidden = !fields.hidden;
    button.setAttribute("aria-expanded", String(!fields.hidden));
  });
  if (resume) {
    history.replaceState(null, "", location.pathname + location.search);
    trigger.click();
  }
});

// The floating box of the starting prompt (frame.html's #prompt-box, filled by "Edit starting prompt…" of the settings box): Discard (data-prompt-close) and Escape empty it, which hides it (app.css: .prompt-box:empty).
(function () {
  function closePrompt() {
    var box = document.getElementById("prompt-box");
    if (box && box.firstChild) {
      box.innerHTML = "";
      return true;
    }
    return false;
  }

  document.addEventListener("click", function (event) {
    if (event.target.closest && event.target.closest("[data-prompt-close]")) {
      closePrompt();
    }
  });
  document.addEventListener("keydown", function (event) {
    if (event.key === "Escape" && closePrompt()) {
      event.preventDefault();
    }
  });
})();

// A Copy button (`button[data-copy]`: the Services page's start lines, the outcome of Add a worker) copies the text of the element its value names to the clipboard (the page is served over HTTPS, so the clipboard API is there) and says "Copied" for 2 seconds.
(function () {
  document.addEventListener("click", function (event) {
    var button = event.target.closest ? event.target.closest("button[data-copy]") : null;
    if (!button) {
      return;
    }
    var source = document.getElementById(button.getAttribute("data-copy"));
    if (!source || !navigator.clipboard) {
      return;
    }
    if (!button.hasAttribute("data-label")) {
      button.setAttribute("data-label", button.textContent);
    }
    navigator.clipboard.writeText(source.textContent).then(function () {
      button.textContent = "Copied";
      clearTimeout(button.sdpCopied);
      button.sdpCopied = setTimeout(function () {
        button.textContent = button.getAttribute("data-label");
      }, 2000);
    }, function () {});
  });
})();

// A field with `data-placeholder-from` (Add a worker's "Shared folder on the GPU machine") shows the value of the field of that name in the same form as its placeholder text, which is what the server uses when it is left empty.
(function () {
  function follow(field) {
    var form = field.form;
    if (!form) {
      return;
    }
    form.querySelectorAll("[data-placeholder-from]").forEach(function (target) {
      if (target.getAttribute("data-placeholder-from") === field.name) {
        target.placeholder = field.value;
      }
    });
  }
  document.addEventListener("input", function (event) {
    if (event.target && event.target.name) {
      follow(event.target);
    }
  });
  document.querySelectorAll("[data-placeholder-from]").forEach(function (target) {
    var source = target.form ? target.form.elements.namedItem(target.getAttribute("data-placeholder-from")) : null;
    if (source && source.value) {
      target.placeholder = source.value;
    }
  });
})();

// The Chat window with a document (.cw.with-doc, _chat_document.html). The right column's tabs Chat and Details show one of its two panes. A change of the document in the conversation (a.docref) says its figure by the number it has in the document now on the page and leads to it: a click scrolls the document there and marks the figure briefly; a figure that is not in the document, or a page without one, leaves the figure's name and no link. When the document is replaced after a turn, the reader stays where they were: the same scroll position (the new article keeps the old one's height until its images and charts are drawn, so that the scroller does not jump) and the Query of the same figures open.
(function () {
  var WAIT_MS = 100;
  var WAITS_MAX = 50;
  var kept = null;

  function article() {
    return document.getElementById("chat-document");
  }

  function figureOf(name) {
    var found = article();
    return Array.prototype.find.call(found ? found.querySelectorAll(".fig[data-figure]") : [], function (figure) {
      return figure.getAttribute("data-figure") === name;
    });
  }

  function draw(link) {
    var name = link.getAttribute("data-figure");
    var figure = name === null ? null : figureOf(name);
    var target = name === null ? article() : figure;
    if (target) {
      link.setAttribute("href", "#" + target.id);
    } else {
      link.removeAttribute("href");
    }
    var said = link.querySelector(".fig-ref");
    var text = figure ? "Figure " + figure.id.replace("figure-", "") : name;
    if (said && said.textContent !== text) {
      said.textContent = text;
    }
  }

  function drawAll() {
    document.querySelectorAll(".cw a.docref").forEach(draw);
  }

  function mark(target) {
    target.classList.remove("marked");
    void target.offsetWidth;
    target.classList.add("marked");
  }

  document.addEventListener("click", function (event) {
    var link = event.target.closest(".cw a.docref[href]");
    var target = link && document.getElementById(link.getAttribute("href").slice(1));
    if (target) {
      event.preventDefault();
      target.scrollIntoView({ behavior: "smooth", block: "start" });
      mark(target);
    }
  });

  function show(tab) {
    tab.parentNode.querySelectorAll("[role=tab]").forEach(function (other) {
      var on = other === tab;
      other.classList.toggle("on", on);
      other.setAttribute("aria-selected", String(on));
      document.getElementById(other.getAttribute("aria-controls")).hidden = !on;
    });
  }

  document.addEventListener("click", function (event) {
    var tab = event.target.closest(".chatcol [role=tab]");
    if (tab) {
      show(tab);
    }
  });

  // Whether every image of the figures has loaded or failed, and every chart is drawn or was given up.
  function settled(found) {
    return Array.prototype.every.call(found.querySelectorAll(".fig"), function (figure) {
      var image = figure.querySelector("img");
      var note = figure.querySelector(".vl-note");
      return (!image || image.complete) && (!note || !note.hidden || figure.classList.contains("vl-drawn"));
    });
  }

  document.addEventListener("htmx:beforeSwap", function (event) {
    var found = event.detail.target;
    if (!found || found.id !== "chat-document" || !event.detail.shouldSwap) {
      return;
    }
    kept = {
      top: found.parentNode.scrollTop,
      height: found.offsetHeight,
      open: Array.prototype.map.call(found.querySelectorAll(".fig details.qry[open]"), function (query) {
        return query.closest(".fig").getAttribute("data-figure");
      })
    };
  });

  // The part is settled in one go with its swap (settle:0ms in the template), so nothing is painted before this, and htmx has done with the new article's attributes and knows its parts: a queued query is read when its Query opens.
  document.addEventListener("htmx:afterSettle", function (event) {
    var found = event.target;
    if (kept && found.id === "chat-document") {
      var place = kept;
      kept = null;
      found.style.minHeight = place.height + "px";
      found.parentNode.scrollTop = place.top;
      place.open.forEach(function (name) {
        var figure = figureOf(name);
        var query = figure && figure.querySelector("details.qry");
        if (query) {
          query.open = true;
        }
      });
      var waits = 0;
      var timer = window.setInterval(function () {
        waits += 1;
        if (settled(found) || waits >= WAITS_MAX) {
          window.clearInterval(timer);
          found.style.minHeight = "";
        }
      }, WAIT_MS);
    }
    drawAll();
  });
  document.addEventListener("DOMContentLoaded", drawAll);
})();

// The menus (`details.menu`: the Management window's, and the versions of a chat's document): one that opens closes the others, and so does a click outside it (toggle does not bubble, so it is caught on its way down).
function closeMenus(but) {
  document.querySelectorAll("details.menu[open]").forEach(function (menu) {
    if (menu !== but) {
      menu.open = false;
    }
  });
}
document.addEventListener("toggle", function (event) {
  if (event.target.matches("details.menu[open]")) {
    closeMenus(event.target);
  }
}, true);
document.addEventListener("click", function (event) {
  closeMenus(event.target.closest("details.menu"));
});

// The Management window's side panels (`.drawer`): an element with `data-open="<id>"` opens the panel of that id and closes any other and the menus; its Close button (`data-close`), the scrim and Escape close it. The focus goes to the panel's first field, else its Close button, and back to what opened it.
(function () {
  var opener = null;

  function close() {
    var panel = document.querySelector(".drawer.open");
    if (!panel) {
      return;
    }
    panel.classList.remove("open");
    if (opener && opener.isConnected) {
      opener.focus();
    }
    opener = null;
  }

  document.addEventListener("click", function (event) {
    var from = event.target.closest("[data-open]");
    if (from) {
      var panel = document.getElementById(from.getAttribute("data-open"));
      if (!panel) {
        return;
      }
      event.preventDefault();
      close();
      closeMenus();
      panel.classList.add("open");
      var menu = from.closest("details.menu");
      opener = menu ? menu.querySelector("summary") : from;
      var first = panel.querySelector(".db input:not([type=hidden]), .db select, .db textarea") || panel.querySelector("[data-close]");
      if (first) {
        first.focus();
      }
    } else if (event.target.closest(".drawer [data-close], .scrim")) {
      event.preventDefault();
      close();
    }
  });
  document.addEventListener("keydown", function (event) {
    if (event.key === "Escape") {
      close();
    }
  });
})();

// The Overview's table of sources (`table.ovt`) is sorted by a click on a column's title (`button[data-sort-by]`): names from A to Z, everything else the largest or newest first, and a second click turns the order round. A cell's value is the `data-sort` of its element, which the parts swap with the cell; a row without one comes last either way. The choice is kept per browser (localStorage `sdp.overviewSort`, "<column>:<direction>") and applied on load, once `/overview/live` has answered and once the background reading of the sources is over (`/overview/figures`), not while it goes on and not after one row's refresh, so that no row moves under the pointer.
(function () {
  var table = document.querySelector("table.ovt");
  if (!table) {
    return;
  }
  var KEY = "sdp.overviewSort";
  var drawn = null;

  function valueOf(row, column) {
    return row.cells[column].querySelector("[data-sort]").getAttribute("data-sort");
  }

  function sortBy(button, direction) {
    var title = button.closest("th");
    var column = title.cellIndex;
    var byName = button.getAttribute("data-sort-by") === "name";
    var turn = direction === "ascending" ? 1 : -1;
    table.querySelectorAll("th[aria-sort]").forEach(function (other) {
      other.removeAttribute("aria-sort");
    });
    title.setAttribute("aria-sort", direction);
    var body = table.tBodies[0];
    Array.from(body.rows).sort(function (a, b) {
      var names = valueOf(a, 0).localeCompare(valueOf(b, 0));
      if (byName) {
        return names * turn;
      }
      var first = valueOf(a, column);
      var second = valueOf(b, column);
      if (first === "" || second === "") {
        return (first === "") - (second === "") || names;
      }
      return (Number(first) - Number(second)) * turn || names;
    }).forEach(function (row) {
      body.appendChild(row);
    });
  }

  function applyKept() {
    var kept = null;
    try {
      kept = window.localStorage.getItem(KEY);
    } catch (error) {}
    var parts = (kept || "").split(":");
    var button = Array.from(table.querySelectorAll("[data-sort-by]")).find(function (one) {
      return one.getAttribute("data-sort-by") === parts[0];
    });
    if (button && (parts[1] === "ascending" || parts[1] === "descending")) {
      sortBy(button, parts[1]);
    } else {
      sortBy(table.querySelector('[data-sort-by="size"]'), "descending");
    }
  }

  table.addEventListener("click", function (event) {
    var button = event.target.closest("[data-sort-by]");
    if (!button) {
      return;
    }
    var column = button.getAttribute("data-sort-by");
    var now = button.closest("th").getAttribute("aria-sort");
    var direction = now ? (now === "ascending" ? "descending" : "ascending") : column === "name" ? "ascending" : "descending";
    sortBy(button, direction);
    try {
      window.localStorage.setItem(KEY, column + ":" + direction);
    } catch (error) {}
  });

  // The values swapped in are in place once htmx has settled; it says so once per element of the answer.
  document.addEventListener("htmx:afterSettle", function (event) {
    var request = event.detail.requestConfig;
    var brings = request && ["/overview/live", "/overview/figures"].includes(request.path.split("?")[0]);
    // While the sources are read, the head's stamp asks for the next figures.
    if (brings && event.detail.xhr !== drawn && !document.querySelector("#ov-stamp[hx-get]")) {
      drawn = event.detail.xhr;
      applyKept();
    }
  });
  applyKept();
})();

// The widths of the Overview's table of sources (`table.ovt`): the handle on the right edge of a column's title (`.col-grip`) is dragged with a mouse, a pen or a finger (pointer capture on the handle, the width drawn live) and Pipeline, which has none, takes the difference; a double-click gives the column its default width again. A column keeps at least 60 px (Source 120), Pipeline 160. The widths are kept per browser (localStorage `sdp.overviewWidths`, a JSON object of a column's `data-sort-by` to its whole pixels; anything else in it is ignored) and drawn on load and when the window's size changes, in a window too narrow for them less wide than kept, so that Pipeline keeps its minimum; what is kept is not rewritten then.
(function () {
  var table = document.querySelector("table.ovt");
  if (!table) {
    return;
  }
  var KEY = "sdp.overviewWidths";
  var PIPELINE = 160;
  var pipeline = table.querySelector("th.steps-col");
  var columns = Array.from(table.querySelectorAll(".col-grip")).map(function (grip) {
    var title = grip.closest("th");
    var name = title.querySelector("[data-sort-by]").getAttribute("data-sort-by");
    // Nothing is drawn yet: the width is the stylesheet's, the default.
    return { name: name, grip: grip, title: title, min: name === "name" ? 120 : 60, standard: title.offsetWidth };
  });

  function read() {
    var found = null;
    try {
      found = JSON.parse(sdpStore.get(KEY));
    } catch (error) {}
    var widths = {};
    columns.forEach(function (column) {
      var width = found && typeof found === "object" && Object.prototype.hasOwnProperty.call(found, column.name) ? found[column.name] : null;
      if (Number.isInteger(width) && width >= column.min && width <= 10000) {
        widths[column.name] = width;
      }
    });
    return widths;
  }

  var kept = read();

  function draw() {
    // How far the widths are over the room beside Pipeline's minimum, and how much of it the kept ones can give.
    var over = PIPELINE - table.parentNode.clientWidth;
    var spare = 0;
    columns.forEach(function (column) {
      over += kept[column.name] || column.standard;
      spare += kept[column.name] ? kept[column.name] - column.min : 0;
    });
    var share = over > 0 && spare > 0 ? Math.min(1, over / spare) : 0;
    columns.forEach(function (column) {
      var width = kept[column.name];
      column.title.style.width = width ? Math.floor(width - (width - column.min) * share) + "px" : "";
    });
  }

  columns.forEach(function (column) {
    var grip = column.grip;
    var drag = null;

    function end(event) {
      if (!drag || event.pointerId !== drag.pointer) {
        return;
      }
      var width = drag.drawn;
      drag = null;
      document.documentElement.classList.remove("col-dragging");
      grip.classList.remove("dragged");
      if (width !== null) {
        kept[column.name] = width;
        sdpStore.set(KEY, JSON.stringify(kept));
      }
    }

    grip.addEventListener("pointerdown", function (event) {
      if (event.pointerType === "mouse" && event.button !== 0) {
        return;
      }
      event.preventDefault();
      var width = column.title.offsetWidth;
      drag = { pointer: event.pointerId, x: event.clientX, width: width, most: width + pipeline.offsetWidth - PIPELINE, drawn: null };
      grip.setPointerCapture(event.pointerId);
      document.documentElement.classList.add("col-dragging");
      grip.classList.add("dragged");
    });
    grip.addEventListener("pointermove", function (event) {
      if (drag && event.pointerId === drag.pointer && (drag.drawn !== null || event.clientX !== drag.x)) {
        drag.drawn = Math.round(Math.max(column.min, Math.min(drag.width + event.clientX - drag.x, drag.most)));
        column.title.style.width = drag.drawn + "px";
      }
    });
    grip.addEventListener("pointerup", end);
    grip.addEventListener("pointercancel", end);
    grip.addEventListener("lostpointercapture", end);
    grip.addEventListener("dblclick", function () {
      delete kept[column.name];
      sdpStore.set(KEY, JSON.stringify(kept));
      draw();
    });
  });

  window.addEventListener("resize", draw);
  draw();
})();

// The Overview's notices (`.ov-notices [data-notice]`): the ✕ of one hides it in this browser until its text changes or it has gone from the page: its line, and where `data-notice` is "whole" the text folded under it too. The texts are kept in localStorage `sdp.overviewDismissed`, a JSON list with the newest last and at most 50 (anything else in it is ignored), and hidden on load and once `/overview/live` has brought its notices.
(function () {
  var box = document.querySelector(".ov-notices");
  if (!box) {
    return;
  }
  var KEY = "sdp.overviewDismissed";
  var MOST = 50;

  function read() {
    var found = null;
    try {
      found = JSON.parse(sdpStore.get(KEY));
    } catch (error) {}
    return Array.isArray(found) ? found.filter(function (text) { return typeof text === "string"; }).slice(-MOST) : [];
  }

  function textOf(notice) {
    var folded = notice.getAttribute("data-notice") === "whole" ? notice.querySelector("p") : null;
    return notice.querySelector(".grow").textContent + (folded ? " " + folded.textContent : "");
  }

  function hide(texts) {
    box.querySelectorAll("[data-notice]").forEach(function (notice) {
      if (texts.indexOf(textOf(notice)) !== -1) {
        notice.hidden = true;
      }
    });
  }

  box.addEventListener("click", function (event) {
    var button = event.target.closest(".dismiss");
    if (!button) {
      return;
    }
    // The button may stand in a <summary>, which must not open or close.
    event.preventDefault();
    var text = textOf(button.closest("[data-notice]"));
    var texts = read().filter(function (other) { return other !== text; }).concat(text).slice(-MOST);
    sdpStore.set(KEY, JSON.stringify(texts));
    hide(texts);
  });

  // Once the page has all its notices, a text that is not among them is forgotten: the same trouble coming back later is shown again.
  function forget(texts) {
    if (box.querySelector("[hx-get^='/overview/live']")) {
      return texts;
    }
    var shown = Array.from(box.querySelectorAll("[data-notice]")).map(textOf);
    var left = texts.filter(function (text) { return shown.indexOf(text) !== -1; });
    if (left.length !== texts.length) {
      sdpStore.set(KEY, JSON.stringify(left));
    }
    return left;
  }

  document.addEventListener("htmx:afterSwap", function () {
    hide(forget(read()));
  });
  hide(read());
})();
