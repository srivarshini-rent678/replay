// replay run viewer: the side panel and live refresh. Plain JavaScript.
"use strict";

let selected = null; // seq of the journal row shown in the panel

function panel() { return document.getElementById("panel"); }

// show opens the panel with the details of a journal row.
function show(seq) {
  const detail = document.getElementById("detail-" + seq);
  if (!detail) { hide(); return; }
  selected = seq;
  const body = panel().querySelector(".body");
  body.replaceChildren(detail.content.cloneNode(true));
  panel().hidden = false;
  for (const row of document.querySelectorAll(".journal tr[data-seq]")) {
    row.classList.toggle("selected", row.dataset.seq === seq);
  }
}

function hide() {
  selected = null;
  panel().hidden = true;
  for (const row of document.querySelectorAll(".journal tr.selected")) row.classList.remove("selected");
}

document.addEventListener("click", (event) => {
  if (event.target.closest("#panel .close")) { hide(); return; }
  const row = event.target.closest(".journal tr[data-seq]");
  if (row) show(row.dataset.seq);
});

document.addEventListener("keydown", (event) => {
  if (event.key === "Escape") { hide(); return; }
  const row = event.target.closest && event.target.closest(".journal tr[data-seq]");
  if (row && event.key === "Enter") show(row.dataset.seq);
});

// While the run (or, on the runs page, any run) is active, the page fetches
// itself every 2s and swaps in the new content. Polling stops once it is over.
const pollInterval = 2000;

async function refresh() {
  try {
    const response = await fetch(location.href, { headers: { Accept: "text/html" } });
    if (!response.ok) return;
    const next = new DOMParser().parseFromString(await response.text(), "text/html");
    const live = next.getElementById("live");
    if (!live) return;
    const scroll = document.querySelector(".strip");
    const left = scroll ? scroll.scrollLeft : 0;
    document.getElementById("live").replaceWith(live);
    const strip = document.querySelector(".strip");
    if (strip) strip.scrollLeft = left;
    document.title = next.title;
    document.body.dataset.active = next.body.dataset.active;
    if (selected !== null) show(selected);
  } finally {
    schedule();
  }
}

function schedule() {
  if (document.body.dataset.active === "true") setTimeout(refresh, pollInterval);
}

schedule();
