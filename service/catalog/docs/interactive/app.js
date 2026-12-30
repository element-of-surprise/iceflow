/*
 * Interactive guide to iceflow/service/catalog.
 * Everything here is an educational illustration of the documented, current behavior: it does not run the Go
 * implementation, touches no Blob store and makes no network requests. Dynamic text is rendered with textContent only.
 */
(function () {
  'use strict';

  const reduceMotion = window.matchMedia('(prefers-reduced-motion: reduce)');
  const narrow = window.matchMedia('(max-width: 900px)');

  // ---------- DOM helpers ----------

  function el(tag, props, kids) {
    const node = document.createElement(tag);
    if (props) {
      for (const key of Object.keys(props)) {
        const v = props[key];
        if (v === undefined || v === null || v === false) continue;
        if (key === 'class') node.className = v;
        else if (key === 'text') node.textContent = v;
        else if (key === 'on') for (const ev of Object.keys(v)) node.addEventListener(ev, v[ev]);
        else if (key === 'checked' || key === 'value' || key === 'disabled' || key === 'selected') node[key] = v;
        else node.setAttribute(key, v === true ? '' : String(v));
      }
    }
    return append(node, kids);
  }

  function append(node, kids) {
    if (kids === undefined || kids === null) return node;
    for (const k of Array.isArray(kids) ? kids : [kids]) {
      if (k === undefined || k === null || k === false) continue;
      node.appendChild(typeof k === 'string' ? document.createTextNode(k) : k);
    }
    return node;
  }

  function clear(node) {
    while (node.firstChild) node.removeChild(node.firstChild);
  }

  // rich turns `backticked` spans into <code> elements; all other text stays plain text.
  function rich(text) {
    const frag = document.createDocumentFragment();
    String(text).split('`').forEach(function (part, i) {
      if (part) frag.appendChild(i % 2 ? el('code', { text: part }) : document.createTextNode(part));
    });
    return frag;
  }

  function plain(text) {
    return String(text).replace(/`/g, '');
  }

  function scrollBehavior() {
    return reduceMotion.matches ? 'auto' : 'smooth';
  }

  function reveal(target, focusNode) {
    target.scrollIntoView({ behavior: scrollBehavior(), block: 'start' });
    if (focusNode) focusNode.focus({ preventScroll: true });
  }

  function inViewport(node) {
    const r = node.getBoundingClientRect();
    return r.top >= 48 && r.top < window.innerHeight - 48;
  }

  // focusIn moves focus to a heading, scrolling only when it is not already comfortably visible.
  function focusIn(container, heading, forceScroll) {
    if (forceScroll || narrow.matches || !inViewport(heading)) reveal(container, heading);
    else heading.focus({ preventScroll: true });
  }

  // listKeys moves focus among sibling buttons with the arrow, Home and End keys.
  function listKeys(ev, all) {
    const i = all.indexOf(ev.currentTarget);
    let next = -1;
    if (ev.key === 'ArrowDown') next = Math.min(i + 1, all.length - 1);
    else if (ev.key === 'ArrowUp') next = Math.max(i - 1, 0);
    else if (ev.key === 'Home') next = 0;
    else if (ev.key === 'End') next = all.length - 1;
    if (next < 0) return;
    ev.preventDefault();
    all[next].focus();
  }

  function bullets(list, cls) {
    return el('ul', { class: cls || 'plain-list' }, list.map(function (x) { return el('li', null, el('span', null, rich(x))); }));
  }

  // ---------- Source links ----------

  // Every reference is [file, line, symbol]; the browser check confirms each line still holds its symbol.
  const ROOTS = {
    'model.go': ['../../../model/model.go', 'model/model.go'],
    'storage.proto': ['../../../../proto/storage/storage.proto', 'proto/storage/storage.proto'],
    'DESIGN.md': ['../../../../DESIGN.md', 'DESIGN.md'],
    'PLAN.md': ['../../../../PLAN.md', 'PLAN.md']
  };

  function sourceLink(ref) {
    const root = ROOTS[ref[0]];
    const href = root ? root[0] : '../../' + ref[0];
    const label = root ? root[1] : 'catalog/' + ref[0];
    return el('a', { class: 'source-link', href: href, title: ref[2], 'data-file': ref[0], 'data-line': ref[1],
      'data-symbol': ref[2] }, [el('span', { class: 'visually-hidden', text: 'Open source file ' }), label + ':' + ref[1],
      el('span', { class: 'visually-hidden', text: ' (' + ref[2] + ')' })]);
  }

  function sources(refs) {
    return [el('p', { class: 'detail-label', text: 'Read the source' }),
      el('ul', { class: 'source-list' }, refs.map(function (r) { return el('li', null, sourceLink(r)); }))];
  }

  // ---------- Layout explorer ----------

  const KIND = {
    mut: { label: 'Mutable', cls: 'kind-mut' },
    imm: { label: 'Immutable', cls: 'kind-imm' },
    lease: { label: 'Lease anchor', cls: 'kind-lease' },
    ext: { label: 'Outside catalog', cls: 'kind-ext' }
  };

  const FOLDERS = [
    { id: 'catalog', label: 'catalog/', depth: 1 },
    { id: 'tx', label: 'transactions/<transaction-id>/', depth: 1 },
    { id: 'att', label: 'attempts/<n>/', depth: 2 },
    { id: 'control', label: 'control/', depth: 1 },
    { id: 'maint', label: 'maintenance/', depth: 1 },
    { id: 'tables', label: 'tables/<namespace>/<name>/', depth: 1 }
  ];

  const LAYOUT = [
    { id: 'current', f: 'catalog', name: 'current.pb', kind: 'mut', path: 'catalog/current.pb', rec: 'CurrentRecord',
      holds: 'One `CurrentRecord`: the genesis pointer or a published pointer naming the current snapshot, its location, SHA-256, sequence, and (when published) the transaction, attempt and proposal digest that installed it. It is the only authority on what is current.',
      writer: '`Bootstrap` creates it with If-None-Match. Afterwards only `Commit` replaces it, If-Match the base ETag, while holding a fresh 60 s lease on this blob inside a paired section.',
      changes: 'Replaced by conditional write; a successful replacement is the publication. A fresh pointer lease also fences any earlier pointer lease.',
      gc: 'Never collected.',
      src: [['layout.go', 33, 'currentName'], ['storage.proto', 165, 'CurrentRecord'], ['commit.go', 37, 'Commit'], ['DESIGN.md', 938, 'Current pointer']] },
    { id: 'snapshot', f: 'catalog', name: 'snapshots/<snapshot-id>.pb', kind: 'imm', path: 'catalog/snapshots/<snapshot-id>.pb', rec: 'SnapshotRecord',
      holds: 'A complete logical catalog version: tables, grants, generation and a hash link (ID, location and SHA-256) to its parent snapshot. Genesis has no parent.',
      writer: '`Bootstrap` writes the genesis snapshot; `Prepare` writes each candidate under a fresh `SnapshotID`. `EncodeSnapshot` and `DecodeSnapshot` are the codec.',
      changes: 'Never. A candidate that is never published simply never becomes reachable from the pointer.',
      gc: 'Never a GC candidate in the current runtime: candidates are table data and result payloads.',
      src: [['layout.go', 80, 'snapshotName'], ['storage.proto', 213, 'SnapshotRecord'], ['snapshot.go', 75, 'EncodeSnapshot'], ['DESIGN.md', 968, 'Immutable catalog snapshot']] },
    { id: 'identity', f: 'tx', name: 'identity.pb', kind: 'imm', path: 'transactions/<transaction-id>/identity.pb', rec: 'IdentityRecord',
      holds: 'The durable binding of an idempotency key to one request digest, kind, mode and admitted deadline. The directory name is the `TransactionID`, a semantic hash of scope, principal and key.',
      writer: '`Identify`, with a conditional create. It holds no gate; its server time comes from the authenticated pointer read.',
      changes: 'Never. The same key and digest returns the existing identity; another digest is an `IdempotencyMismatch`.',
      gc: 'Never collected.',
      src: [['layout.go', 84, 'identityName'], ['storage.proto', 222, 'IdentityRecord'], ['identify.go', 219, 'transactionID'], ['DESIGN.md', 2262, 'Begin and durable identity']] },
    { id: 'status', f: 'tx', name: 'status.pb', kind: 'mut', path: 'transactions/<transaction-id>/status.pb', rec: 'StatusRecord',
      holds: 'The transaction\u2019s attempt history: one `AttemptStatus` per attempt with its phase or terminal outcome and evidence, plus `active_attempt` while one attempt is not terminal.',
      writer: '`Identify` creates the first version. After that it is replaced only inside a gate section, at the next `revision`.',
      changes: 'Conditional replacement. Phases only move forward and a terminal entry is never rewritten.',
      gc: 'Never collected.',
      src: [['layout.go', 86, 'statusName'], ['storage.proto', 369, 'StatusRecord'], ['registry.go', 189, 'saveStatus'], ['DESIGN.md', 2227, 'Transaction state']] },
    { id: 'intent', f: 'att', name: 'intent.pb', kind: 'imm', path: 'transactions/<transaction-id>/attempts/<n>/intent.pb', rec: 'IntentRecord',
      holds: 'What the attempt was admitted to do: base snapshot and ETag, registration, roots manifest, reservation (writers), effective sets and digests, output prefixes and deadline. A read-only attempt\u2019s only prefix is its own attempt-control directory.',
      writer: '`Pin` for a durable read or writer, inside the gate, before the attempt becomes `NEW`.',
      changes: 'Never. `Prepare` and `Commit` reload it rather than trusting the caller.',
      gc: 'Never collected.',
      src: [['layout.go', 93, 'intentName'], ['storage.proto', 393, 'IntentRecord'], ['pin.go', 71, 'Pin']] },
    { id: 'upload', f: 'att', name: 'uploads/<sha256(location)>.pb', kind: 'imm', path: 'transactions/<transaction-id>/attempts/<n>/uploads/<sha256(location)>.pb', rec: 'UploadIntentRecord',
      holds: 'One typed object the attempt intends to write, recorded before any of its bytes are sent. The file name is the SHA-256 of the object\u2019s canonical location.',
      writer: '`RecordUpload` for table objects. `Prepare` records its result payload and candidate snapshot, and `CompleteRead` its result payload, the same way.',
      changes: 'Never.',
      gc: 'Never collected. It is evidence about what an attempt could have written.',
      src: [['layout.go', 179, 'uploadName'], ['storage.proto', 425, 'UploadIntentRecord'], ['upload.go', 34, 'RecordUpload']] },
    { id: 'objects', f: 'att', name: 'objects.pb', kind: 'ext', path: 'transactions/<transaction-id>/attempts/<n>/objects.pb', rec: 'InventoryRecord',
      holds: 'The executor\u2019s inventory of the objects it wrote for this attempt.',
      writer: 'For table outputs the executor supplies it. Prepare and prepared Commit check every listed name and role against the attempt\u2019s output prefixes, then read the individual upload intents and compare the complete descriptors. This does not confirm payloads or find omitted files.',
      changes: 'Table output inventories are immutable. Ownership-only publication uses an empty inventory.',
      gc: 'Never collected by the catalog.',
      src: [['layout.go', 170, 'inventoryName'], ['storage.proto', 434, 'InventoryRecord'], ['publish.go', 562, 'checkInventory']] },
    { id: 'validation', f: 'att', name: 'validation.pb', kind: 'ext', path: 'transactions/<transaction-id>/attempts/<n>/validation.pb', rec: 'ValidationRecord',
      holds: 'The executor\u2019s validation receipt for the candidate: the attempt, request and base, table-state digests, constraint graph, effective sets and every changed table\u2019s base and candidate images.',
      writer: 'The executor, outside catalog. Catalog checks it against the intent and candidate in `checkValidation`; it does not recompile the command\u2019s DDL.',
      changes: 'Catalog never writes it.',
      gc: 'Never collected by the catalog.',
      src: [['layout.go', 109, 'validationName'], ['storage.proto', 476, 'ValidationRecord'], ['publish.go', 481, 'checkValidation']] },
    { id: 'result', f: 'att', name: 'result.pb', kind: 'imm', path: 'transactions/<transaction-id>/attempts/<n>/result.pb', rec: 'ResultPayload',
      holds: 'The transaction\u2019s result rows, written before the outcome that references them.',
      writer: '`Prepare` for a writer, `CompleteRead` for a durable read.',
      changes: 'Never.',
      gc: 'The only transaction file GC may collect. If the terminal attempt records it as its result, at that result\u2019s recorded expiry. If the attempt ended uncommitted, conflicted or as a failed read without recording it, the collecting Store\u2019s `ResultPayload` retention after the attempt became terminal.',
      src: [['layout.go', 101, 'resultName'], ['storage.proto', 963, 'ResultPayload'], ['gc.go', 421, 'expiry']] },
    { id: 'proposal', f: 'att', name: 'proposal.pb', kind: 'imm', path: 'transactions/<transaction-id>/attempts/<n>/proposal.pb', rec: 'ProposalRecord',
      holds: 'The prepared proposal, including the exact pointer bytes `Commit` will send.',
      writer: '`Prepare`, as its last create, after the upload intents, result and candidate snapshot.',
      changes: 'Never. Preparing the same candidate again returns the stored proposal.',
      gc: 'Never collected.',
      src: [['layout.go', 97, 'proposalName'], ['storage.proto', 519, 'ProposalRecord'], ['prepare.go', 34, 'Prepare']] },
    { id: 'lifetimes', f: 'control', name: 'lifetimes.pb', kind: 'mut', path: 'control/lifetimes.pb', rec: 'LifetimesRecord',
      holds: 'The lifetime registry: live registrations, at most one publication reservation, and every sweep reference. A lease on this blob is the 15 s lifetime gate.',
      writer: 'Gate sections, by conditional replacement at the next revision.',
      changes: 'Saving drops `CLOSED` registrations. Sweep references are never removed, so tombstones are permanent.',
      gc: 'Never collected.',
      src: [['layout.go', 34, 'lifetimesName'], ['storage.proto', 610, 'LifetimesRecord'], ['registry.go', 58, 'saveRegistry'], ['DESIGN.md', 3849, 'Lifetime protection and deletion-fenced GC']] },
    { id: 'publication', f: 'control', name: 'publication', kind: 'lease', path: 'control/publication', rec: '(lease only)',
      holds: 'Nothing meaningful: an empty anchor whose renewable 60 s lease is the publication lane.',
      writer: '`Reserve` acquires the lane; `RenewReservation` renews it; `ReleaseReservation` releases it.',
      changes: 'Only its lease changes.',
      gc: 'Never collected.',
      src: [['layout.go', 35, 'publicationName'], ['lane.go', 20, 'Reserve'], ['io.go', 25, 'laneLease'], ['DESIGN.md', 4560, 'Global publication admission and liveness']] },
    { id: 'roots', f: 'control', name: 'roots/<sha256>.pb', kind: 'imm', path: 'control/roots/<sha256>.pb', rec: 'RootsRecord',
      holds: 'A content-addressed manifest of the snapshots a registration or sweep protects.',
      writer: '`Pin` for each registration; `FenceDeletion` for each sweep.',
      changes: 'Never.',
      gc: 'Never collected.',
      src: [['layout.go', 125, 'rootsName'], ['storage.proto', 622, 'RootsRecord']] },
    { id: 'genesis', f: 'control', name: 'genesis/<authorization-id>.pb', kind: 'ext', path: 'control/genesis/<authorization-id>.pb', rec: 'AuthorizationRecord',
      holds: 'An uploaded, signed genesis authorization with a validity window.',
      writer: 'An operator, outside catalog. `Bootstrap` verifies its signature through the injected `SignatureVerifier`.',
      changes: 'Catalog never writes it.',
      gc: 'Never collected.',
      src: [['layout.go', 127, 'genesisAuthorizationName'], ['storage.proto', 666, 'AuthorizationRecord'], ['bootstrap.go', 43, 'Bootstrap']] },
    { id: 'recovery', f: 'control', name: 'recovery/<authorization-id>.pb', kind: 'ext', path: 'control/recovery/<authorization-id>.pb', rec: 'AuthorizationRecord',
      holds: 'A signed authorization for a recovery generation.',
      writer: 'An operator, outside catalog. A proposal that recovers a generation is accepted only while this authorization is certainly in force, checked at `Prepare` and again in `Commit`.',
      changes: 'Catalog never writes it.',
      gc: 'Never collected.',
      src: [['layout.go', 129, 'recoveryAuthorizationName'], ['storage.proto', 666, 'AuthorizationRecord']] },
    { id: 'receipt', f: 'control', name: 'genesis/receipts/<sha256>.pb', kind: 'imm', path: 'control/genesis/receipts/<sha256>.pb', rec: 'GenesisValidationRecord',
      holds: 'The genesis validation receipt the genesis snapshot references.',
      writer: '`Bootstrap`: receipt first, then the genesis snapshot, lease anchors and registry, and finally the pointer.',
      changes: 'Never; a create accepts only identical existing bytes.',
      gc: 'Never collected.',
      src: [['layout.go', 131, 'genesisReceiptName'], ['storage.proto', 729, 'GenesisValidationRecord']] },
    { id: 'generation', f: 'control', name: 'generations/<generation>/<sha256>.pb', kind: 'ext', path: 'control/generations/<generation>/<sha256>.pb', rec: 'GenerationRecord',
      holds: 'A cluster generation record that snapshots and pointers reference.',
      writer: 'Outside catalog. Catalog reads, verifies and caches it.',
      changes: 'Catalog never writes it.',
      gc: 'Never collected.',
      src: [['layout.go', 133, 'generationName'], ['storage.proto', 708, 'GenerationRecord']] },
    { id: 'gclease', f: 'maint', name: 'gc-lease', kind: 'lease', path: 'maintenance/gc-lease', rec: '(lease only)',
      holds: 'An empty anchor whose 60 s lease admits one GC worker.',
      writer: '`FenceDeletion` holds it for its whole pass without renewal; `CompleteDeletion` renews it before each delete.',
      changes: 'Only its lease changes.',
      gc: 'Never collected.',
      src: [['layout.go', 36, 'gcLeaseName'], ['gc.go', 36, 'gcWorkerLease'], ['gc.go', 71, 'FenceDeletion']] },
    { id: 'sweep', f: 'maint', name: 'sweeps/<sweep-id>.pb', kind: 'imm', path: 'maintenance/sweeps/<sweep-id>.pb', rec: 'SweepRecord',
      holds: 'A sealed deletion plan: the frozen snapshot and sequence, registry revision, freeze time and the roots and candidates manifests.',
      writer: '`FenceDeletion`. It becomes a plan only when the registry gains a `SEALED` reference to it by CAS.',
      changes: 'Never. `COMPLETE` is recorded in its registry reference, which is never removed.',
      gc: 'Never collected; its registry reference is a permanent tombstone.',
      src: [['layout.go', 137, 'sweepName'], ['storage.proto', 769, 'SweepRecord'], ['gc.go', 100, 'SealedDeletions']] },
    { id: 'candidates', f: 'maint', name: 'candidates/<sha256>.pb', kind: 'imm', path: 'maintenance/candidates/<sha256>.pb', rec: 'CandidatesRecord',
      holds: 'The exact objects a plan may delete, each with its ETag and reason (`UNREFERENCED` or `RESULT_EXPIRED`).',
      writer: '`FenceDeletion`, before sealing.',
      changes: 'Never.',
      gc: 'Never collected.',
      src: [['layout.go', 139, 'candidatesName'], ['storage.proto', 753, 'Candidate'], ['gc.go', 141, 'CompleteDeletion']] },
    { id: 'tables', f: 'tables', name: 'attempts/<transaction-id>/<n>/', kind: 'ext', path: 'tables/<namespace>/<name>/attempts/<transaction-id>/<n>/', rec: '(table data)',
      holds: 'An attempt\u2019s output prefix for one table: data, delete and index files the executor writes.',
      writer: 'The executor, outside catalog, after each object is recorded with `RecordUpload`. Each object must lie strictly beneath an admitted prefix.',
      changes: 'Objects are written once. Published snapshots reference them; an attempt that never publishes leaves them unreferenced.',
      gc: 'A candidate once no frozen root\u2019s closure names it, no live registration protects its prefix, no sealed plan holds it, and it is older than `OrphanGrace` by conservative server time.',
      src: [['layout.go', 120, 'tableAttemptDir'], ['upload.go', 35, 'RecordUpload'], ['DESIGN.md', 3763, 'Retention and orphan eligibility']] }
  ];

  const LAYOUT_BY_ID = new Map(LAYOUT.map(function (x) { return [x.id, x]; }));
  const layoutTree = document.getElementById('layout-tree');
  const layoutDetail = document.getElementById('layout-detail');
  const layoutStatus = document.getElementById('layout-status');
  const treeButtons = new Map();
  let layoutSel = 'current';

  function renderLayoutTree() {
    const list = el('ul', { class: 'layout-list' });
    FOLDERS.forEach(function (folder) {
      list.appendChild(el('li', { class: 'tree-folder', 'data-depth': folder.depth, 'aria-hidden': 'true', text: folder.label }));
      LAYOUT.filter(function (x) { return x.f === folder.id; }).forEach(function (x) {
        const k = KIND[x.kind];
        const btn = el('button', { type: 'button', class: 'tree-item', 'data-depth': folder.depth, 'data-id': x.id,
          on: { click: function () { selectLayout(x.id, true); }, keydown: function (ev) { listKeys(ev, Array.from(treeButtons.values())); } } }, [
          el('span', { class: 'tree-name' }, [el('span', { class: 'visually-hidden', text: dirOf(x) }), x.name]),
          el('span', { class: 'badge ' + k.cls, text: k.label })]);
        treeButtons.set(x.id, btn);
        list.appendChild(el('li', null, btn));
      });
    });
    layoutTree.appendChild(list);
  }

  function dirOf(x) {
    return x.path.slice(0, x.path.length - x.name.length);
  }

  function selectLayout(id, announce) {
    const x = LAYOUT_BY_ID.get(id);
    if (!x) return;
    layoutSel = id;
    treeButtons.forEach(function (btn, key) {
      if (key === id) btn.setAttribute('aria-current', 'true');
      else btn.removeAttribute('aria-current');
    });
    renderLayoutDetail();
    if (announce) {
      layoutStatus.textContent = 'Showing ' + x.path + ', ' + KIND[x.kind].label.toLowerCase() + '.';
      if (narrow.matches) reveal(layoutDetail, document.getElementById('layout-detail-title'));
    }
  }

  function renderLayoutDetail() {
    const x = LAYOUT_BY_ID.get(layoutSel);
    const k = KIND[x.kind];
    clear(layoutDetail);
    append(layoutDetail, [
      el('div', { class: 'detail-head' }, [el('h3', { id: 'layout-detail-title', tabindex: '-1', text: x.name }),
        el('span', { class: 'badge ' + k.cls, text: k.label })]),
      el('p', { class: 'detail-path', text: '<prefix>/' + x.path + ' \u00b7 ' + x.rec }),
      el('dl', { class: 'layout-facts' }, [
        el('dt', { text: 'Holds' }), el('dd', null, rich(x.holds)),
        el('dt', { text: 'Written by' }), el('dd', null, rich(x.writer)),
        el('dt', { text: 'Changes' }), el('dd', null, rich(x.changes)),
        el('dt', { text: 'Garbage collection' }), el('dd', null, rich(x.gc))])
    ]);
    append(layoutDetail, sources(x.src));
  }

  // ---------- Lifecycle stepper ----------

  const SEC = {
    none: { label: 'No gate', cls: 'sec-none' },
    gate: { label: 'Gate-only', cls: 'sec-gate' },
    paired: { label: 'Paired', cls: 'sec-paired' },
    outside: { label: 'Outside catalog', cls: 'sec-outside' },
    lane: { label: 'Lane lease', cls: 'kind-lease' }
  };

  const IDENTIFY = { t: 'Identify', o: 'Identify', sec: ['none'], ph: -1,
    call: 'Identify(ctx, IdentityArgs) (Identity, error)',
    state: [['TransactionID', 'H_sem of scope, principal and idempotency key'], ['status.pb', 'created with no attempt'],
      ['Registration', 'none yet']],
    body: ['Authenticates the fresh credential as the command\u2019s principal. `Identify` holds no gate: its server time comes from the authenticated current-pointer read.',
      ['The admitted deadline must be certainly ahead of the server, and is capped at `MaximumLifetime` past the server time\u2019s lower bound; `created_at` is the upper bound.',
        'Creates `identity.pb`, then the initial `status.pb`. A crash between the two is repaired by the next `Identify`.',
        'The same key and request digest returns the existing identity with `Existing` set, its own deadline and its active or latest attempt; another digest is an `IdempotencyMismatch`.']],
    writes: ['identity.pb', 'status.pb'],
    watch: ['`Existing` only says this call did not prove it created the record. It is not an outcome.'],
    src: [['identify.go', 26, 'Identify'], ['identify.go', 219, 'transactionID'], ['DESIGN.md', 2262, 'Begin and durable identity']] };

  const PATHS = [
    { id: 'writer', title: 'Writer (publication)', sub: 'Identify, reserve, pin, prepare, commit, resolve',
      phases: ['ADMITTING', 'NEW', 'PREPARED', 'COMMITTING', 'TERMINAL'],
      steps: [IDENTIFY,
        { t: 'Reserve the publication lane', o: 'Reserve', sec: ['lane', 'paired'], ph: 0,
          call: 'Reserve(ctx, ReserveArgs) (model.PublicationTicket, error)',
          state: [['Attempt', 'allocated, ADMITTING'], ['Reservation', 'the only one in lifetimes.pb, renewable expiry'],
            ['Lane', 'control/publication lease held']],
          body: ['Waits at most `PublicationWait` for the renewable 60 s lease on `control/publication`; `PublicationQueue` bounds this process\u2019s waiting requests.',
            ['In a paired section, fences and resolves the attempt of any previous reservation and any active attempt of this transaction.',
              'Allocates the new attempt as `ADMITTING` and installs its reservation, whose hard deadline is no later than the admitted deadline.',
              'A transaction that already committed is refused with a permanent `AlreadyExists`.'],
            'Nothing renews or releases the ticket automatically: the holder calls `RenewReservation` and, at the end, `ReleaseReservation`.'],
          writes: ['control/lifetimes.pb', 'status.pb'],
          watch: ['There is one publication lane for the whole catalog, so writers publish one at a time.'],
          src: [['lane.go', 20, 'Reserve'], ['io.go', 25, 'laneLease'], ['DESIGN.md', 4560, 'Global publication admission and liveness']] },
        { t: 'Pin the base snapshot', o: 'Pin(PinWriter)', sec: ['none', 'gate'], ph: 1,
          call: 'Pin(ctx, PinArgs{Kind: PinWriter, ...}) (Pinned, error)',
          state: [['Registration', 'WRITER, live, renewable'], ['Attempt', 'NEW, with intent, registration ID and base ETag'],
            ['Base', 'always the current snapshot']],
          body: ['Outside the gate: authenticates, reads the current catalog, checks the plan against it, authorizes by current grants (`CheckRead`, `CheckExecute`, `CheckPublisher` at admission), then requires each restore to read its table, by name and UUID, from the base or a verified restore root, and resolves the base\u2019s data closure.',
            ['In a gate-only section: checks the closure against every sweep tombstone and requires the pointer unchanged (up to `pinTries` = 3 attempts).',
              'Requires the reservation still held and the attempt still `ADMITTING`.',
              'Creates the roots manifest, then `intent.pb`; admits the registration within `Writers` and saves the registry.',
              'Saves the attempt `NEW` with its execution evidence.'],
            'The writer\u2019s attempt was allocated by `Reserve`; `Pin` does not allocate another.'],
          writes: ['control/roots/<sha256>.pb', 'intent.pb', 'control/lifetimes.pb', 'status.pb'],
          watch: ['Lifetime protection starts here: every registration live when a sweep freezes is one of that sweep\u2019s roots.'],
          src: [['pin.go', 71, 'Pin'], ['pin.go', 27, 'pinTries'], ['registry.go', 111, 'admit'], ['storage.proto', 393, 'IntentRecord']] },
        { t: 'Execute, record uploads, renew', o: 'RecordUpload \u00b7 Renew', sec: ['outside', 'none', 'gate'], ph: 1,
          call: 'RecordUpload(ctx, UploadArgs) error \u00b7 Renew(ctx, model.Registration) \u00b7 RenewReservation(ctx, ticket)',
          state: [['Attempt', 'still NEW (EXECUTING is never written today)'], ['Uploads', 'one intent per object, before its bytes'],
            ['Registration', 'renewed within its hard deadline']],
          body: ['The executor does the work outside catalog. It writes table objects beneath the attempt\u2019s output prefixes, then `objects.pb` and `validation.pb`.',
            ['`RecordUpload` creates one upload intent per object before any byte is sent. It holds no gate: the object must lie strictly beneath an admitted output prefix and the local clock must show the registration certainly unexpired.',
              '`Renew` extends the registration and `RenewReservation` the ticket, never past their hard deadlines.',
              'An expired registration is never revived: the holder must stop its I/O and pin again.']],
          writes: ['uploads/<sha256(location)>.pb', 'tables/\u2026/attempts/<tx>/<n>/ (executor)', 'objects.pb (executor)', 'validation.pb (executor)'],
          watch: ['`RecordUpload` does not keep names protected. If the registration expires meanwhile a sweep may collect the attempt\u2019s output; `Prepare` rechecks the registration and tombstones before the objects are used.'],
          src: [['upload.go', 35, 'RecordUpload'], ['pin.go', 878, 'Renew'], ['lane.go', 254, 'RenewReservation']] },
        { t: 'Prepare the proposal', o: 'Prepare', sec: ['none', 'gate'], ph: 2,
          call: 'Prepare(ctx, PreparedArgs) (model.PreparedProposal, error)',
          state: [['Attempt', 'PREPARED, with its publication capability'], ['Pointer', 'unchanged: nothing is published'],
            ['proposal.pb', 'stored with the exact pointer bytes']],
          body: ['Outside any section it reloads the identity, intent, base and roots, requires the admitted plan, and checks that the candidate changes the base exactly as the command authorizes, that the validation receipt covers exactly that change, that the inventory stays beneath the output prefixes, and that the result fits `ResultRows` and `ResultBytes`.',
            ['A fresh proposal gets a new `SnapshotID`, commit time and publication lease ID.',
              'Creates upload intents, `result.pb`, the candidate snapshot and `proposal.pb`, in that order, while the registration is certainly unexpired.',
              'In a gate-only section: registration live, reservation held and unexpired, no tombstone on the output, attempt still executing. Then it saves `PREPARED` with the capability.'],
            'Preparing the same candidate again returns the stored proposal. Another stored proposal, result or candidate is a permanent `AlreadyExists`.'],
          writes: ['uploads/\u2026', 'result.pb', 'catalog/snapshots/<new-id>.pb', 'proposal.pb', 'status.pb'],
          watch: ['Preparing is not publishing. The candidate snapshot stays unreachable until `Commit` replaces the pointer.'],
          src: [['prepare.go', 34, 'Prepare'], ['publish.go', 481, 'checkValidation'], ['storage.proto', 519, 'ProposalRecord'], ['DESIGN.md', 2293, 'Prepare']] },
        { t: 'Commit: the pointer CAS', o: 'Commit', sec: ['paired'], ph: 3,
          call: 'Commit(ctx, CommitArgs) (model.TransactionResult, error)',
          state: [['status.pb', 'COMMITTING, saved before the lease ID is sent'], ['current.pb', 'If-Match base ETag \u2192 proposal bytes'],
            ['On acknowledgement', 'COMMITTED with commit_ack and result expiry; if that save fails, resolution decides']],
          body: ['Authenticates again and reloads every authoritative input from durable records, including the protected restore roots its restores read, which must still hold each restored table by name and UUID; they must agree exactly as `Prepare` left them.',
            ['Gate: registration live and certainly unexpired, reservation held and certainly unexpired, no tombstone, attempt still `PREPARED` with the same capability.',
              'Saves `COMMITTING` before the publication lease ID is ever sent: acquiring that pointer lease is the capability\u2019s only use.',
              'Under the pointer lease: rechecks registry and status, requires the pointer to be exactly the base, re-authenticates, rechecks `CheckExecute`, `CheckPublisher` at publication and any recovery authorization.',
              'Sends exactly the proposal\u2019s pointer bytes, If-Match the base ETag. That conditional write is the publication.'],
            'An acknowledged write is recorded `COMMITTED` before the registration is closed. The reservation is still held. If recording `COMMITTED` fails, the acknowledged publication stands, and `Commit` returns what resolution can verify.'],
          writes: ['status.pb', 'catalog/current.pb'],
          watch: ['From the `COMMITTING` save on, the capability may have been used, so a failure is resolved rather than retried blindly. A verified outcome (`Committed`, `Uncommitted` or `Conflicted`) is returned as proven. Otherwise the result is `Indeterminate`: usually with a retryable `IndeterminateCommit`, but with the caller\u2019s context error if its context ended, or with the resolution\u2019s own error, such as a permanent `CorruptMetadata` or a failed status read. Try it in the resolution explorer.'],
          src: [['commit.go', 37, 'Commit'], ['commit.go', 148, 'committing'], ['commit.go', 338, 'publish'], ['commit.go', 482, 'acknowledge'], ['DESIGN.md', 2329, 'Commit']] },
        { t: 'Resolve or look up', o: 'ResolveTransaction \u00b7 Lookup', sec: ['none', 'paired'], maybe: [2, 3, 4],
          call: 'ResolveTransaction(ctx, model.TransactionID) \u00b7 Lookup(ctx, LookupArgs) (model.Receipt, error)',
          state: [['Outcome', 'Committed, Uncommitted, Conflicted or Indeterminate'],
            ['status.pb', 'Not guaranteed TERMINAL: only once `Commit` or a fence saved it. A read-only proof of `Committed`, or an unresolved attempt, can leave `COMMITTING`; `PREPARED` if `Commit`\u2019s `COMMITTING` save never applied.'],
            ['Execution', 'never started again']],
          body: ['`ResolveTransaction` returns a terminal attempt\u2019s outcome only after verifying its retained proof. A nonterminal attempt is `Committed` if the authenticated ancestry already publishes it; that search holds no lease and writes nothing, so the status stays nonterminal until a later fence.',
            ['Otherwise, once its reservation has certainly lapsed, the attempt is fenced under a fresh gate and pointer lease and resolved from the verified ancestry; the fence saves the terminal status.',
              'An attempt that stays unresolved returns `Indeterminate`, usually with a retryable `IndeterminateCommit`; its stored status must be reread, not assumed. An unknown transaction is `NotFound`.',
              '`Lookup` answers by idempotency key with a `Receipt`, through the same resolution (it may fence). It never starts or admits execution and stays usable after the deadline.']],
          writes: ['status.pb (only by a fence)'],
          watch: ['A timeout never proves an abort. Poll with the same key; never repeat the work under a new idempotency key.'],
          src: [['outcome.go', 23, 'ResolveTransaction'], ['fence.go', 103, 'resolve'], ['lookup.go', 26, 'Lookup'], ['DESIGN.md', 2359, 'Conditional-write outcomes and resolution']] },
        { t: 'Release the ticket and registration', o: 'ReleaseReservation \u00b7 Release', sec: ['paired'], ph: 4,
          call: 'ReleaseReservation(ctx, model.PublicationTicket) error \u00b7 Release(ctx, ReleaseArgs) error',
          state: [['Reservation', 'removed, lane released'], ['Registration', 'closed'], ['Nonterminal attempt', 'fenced and resolved first']],
          body: ['`ReleaseReservation` works in a paired section: a reserved attempt that is not terminal is fenced and resolved, then the reservation is removed and the lane released.',
            ['`Release` of a terminal attempt only closes its registration, once the retained evidence verifies.',
              'For a nonterminal writer `Cause` is required: the attempt is fenced under a fresh pointer lease and resolved by the ancestry found, recording `Cause` if it did not publish.',
              'Releasing an ended registration again succeeds.'],
            '`Close` stops new operations and waits for running ones. It aborts nothing: whatever a holder does not release simply expires.'],
          writes: ['control/lifetimes.pb', 'status.pb (if fenced)'],
          watch: ['Release only after every read, write and delivery the registration protects has stopped.'],
          src: [['lane.go', 374, 'ReleaseReservation'], ['pin.go', 960, 'Release'], ['catalog.go', 407, 'Close'], ['DESIGN.md', 2449, 'Abort and shutdown']] }
      ] },
    { id: 'read', title: 'Durable read', sub: 'A read-only transaction with a stored result',
      phases: ['ADMITTING', 'NEW', 'TERMINAL'],
      steps: [IDENTIFY,
        { t: 'Pin and allocate the attempt', o: 'Pin(PinDurableRead)', sec: ['none', 'gate'], ph: 1,
          call: 'Pin(ctx, PinArgs{Kind: PinDurableRead, ...}) (Pinned, error)',
          state: [['Attempt', 'allocated here: ADMITTING, then NEW'], ['Registration', 'live, renewable'],
            ['Output prefix', 'its own attempt-control directory only']],
          body: ['The same outside-gate work as any pin: authenticate, read the current catalog, check the plan, authorize by current grants and resolve the closure. A durable read always pins the current snapshot.',
            ['In one gate-only section: an earlier active attempt, which must already have stopped, is resolved; the read\u2019s attempt is allocated and saved `ADMITTING`.',
              'Creates the roots manifest and `intent.pb`, admits the registration within `Readers`, and saves the attempt `NEW`.']],
          writes: ['status.pb', 'control/roots/<sha256>.pb', 'intent.pb', 'control/lifetimes.pb'],
          watch: ['No reservation: a durable read never uses the publication lane and never changes the pointer.'],
          src: [['pin.go', 71, 'Pin'], ['registry.go', 211, 'allocate'], ['DESIGN.md', 4623, 'Read-registration and cache capacity']] },
        { t: 'Read and renew', o: 'Renew', sec: ['outside', 'gate'], ph: 1,
          call: 'Renew(ctx, model.Registration) (model.Registration, error)',
          state: [['Attempt', 'NEW'], ['Registration', 'renewed within its hard deadline']],
          body: ['The executor reads the pinned snapshot\u2019s data outside catalog.',
            ['`Renew` succeeds only while the registration is certainly unexpired, is exactly the one the handle names, and no tombstone covers its output prefixes.',
              'An expired registration is never revived.']],
          writes: ['control/lifetimes.pb'],
          watch: ['A registration that has never expired cannot have its snapshot closure swept.'],
          src: [['pin.go', 878, 'Renew']] },
        { t: 'Complete or fail the read', o: 'CompleteRead \u00b7 Release(Cause)', sec: ['none', 'gate'], ph: 2,
          call: 'CompleteRead(ctx, CompleteReadArgs) (model.Receipt, error)',
          state: [['Success', 'READ_COMPLETE with read_completion and result expiry'], ['Stopped early', 'READ_FAILED with reason and read_stop'],
            ['Registration', 'closed']],
          body: ['`CompleteRead` reloads the identity and intent and bounds the result. While the registration is certainly unexpired it creates the result\u2019s upload intent, then `result.pb`.',
            ['In a gate-only section: attempt still executing, registration live and certainly unexpired, no tombstone. It is saved `READ_COMPLETE` at its pinned base with the result\u2019s expiry, and the registration is closed once that evidence verifies.',
              'Completing again returns the verified receipt; another stored result is a permanent `AlreadyExists`.',
              'A read that stops early is ended by `Release` with a `Cause`: `READ_FAILED` with a `ReadStop` (registration, incarnation, registry revision, stopped-at time).']],
          writes: ['uploads/\u2026', 'result.pb', 'status.pb', 'control/lifetimes.pb'],
          watch: ['`ReadStop` shows the read joined and stopped its I/O. It is not a publication fence.'],
          src: [['read.go', 31, 'CompleteRead'], ['storage.proto', 324, 'ReadStop'], ['pin.go', 960, 'Release']] },
        { t: 'Look up the receipt', o: 'Lookup', sec: ['none'], ph: 2,
          call: 'Lookup(ctx, LookupArgs) (model.Receipt, error)',
          state: [['Receipt', 'ReadComplete, Pending, or the recorded failure'], ['Rows', 'never returned in v1']],
          body: ['`Lookup` authenticates fresh and returns the verified read completion, `Pending` until the attempt is terminal, or the recorded failure.',
            ['With `OutcomeOnly` the receipt is all that is asked for.',
              'Without it, stored rows are asked for too, which v1 cannot authorize: until the result has certainly expired the verified receipt comes back with a permanent `UnsupportedOperation`.',
              'An unknown key is `NotFound`, which does not prove a delayed admission cannot still arrive.']],
          writes: [],
          watch: ['`Lookup` never starts, admits or re-executes anything.'],
          src: [['lookup.go', 26, 'Lookup'], ['catalog.go', 219, 'LookupArgs']] }
      ] },
    { id: 'cursor', title: 'Cursor', sub: 'An ordinary reader, optionally of a historical snapshot',
      phases: null,
      steps: [
        { t: 'Pin a snapshot', o: 'Pin(PinCursor)', sec: ['none', 'gate'], ph: -1,
          call: 'Pin(ctx, PinArgs{Kind: PinCursor, Snapshot: optional}) (Pinned, error)',
          state: [['Registration', 'READER, no attempt, no output prefix'], ['Snapshot', 'current, or a retained ancestor']],
          body: ['A cursor has no transaction and no attempt. It authenticates the fresh credential as its `Principal` and authorizes its `Sources` against current grants.',
            ['The zero `Snapshot` pins the current snapshot. Otherwise it must be on the current ancestry, and its history retention window must not have certainly ended.',
              'A historical root whose closure was already swept is reported as expired, not as corrupt.',
              'Admission closes certainly expired readers that have no attempt, making room.']],
          writes: ['control/roots/<sha256>.pb', 'control/lifetimes.pb'],
          watch: ['`View.Pointer` and `View.ETag` are the current pointer the admission was checked against; `View.Snapshot` is the pinned one.'],
          src: [['pin.go', 71, 'Pin'], ['catalog.go', 137, 'PinArgs'], ['catalog.go', 161, 'Pinned']] },
        { t: 'Read', o: 'Current \u00b7 At', sec: ['none', 'outside'], ph: -1,
          call: 'Current(ctx) (View, error) \u00b7 At(ctx, model.SnapshotID) (model.ImCatalogSnapshot, error)',
          state: [['Snapshot', 'immutable model value'], ['Table data', 'read outside catalog']],
          body: ['The caller reads `Pinned.View`. `Current` returns the authenticated current view; `At` returns a snapshot of the authenticated current catalog\u2019s committed ancestry.',
            ['Snapshots are immutable model values decoded from protobuf records. Local caches only accelerate verified reads; they never decide what is current.',
              'Scanning table data is the query engine\u2019s job, not catalog\u2019s.']],
          writes: [],
          watch: ['Reading a snapshot does not protect it. Only the registration does.'],
          src: [['chain.go', 148, 'Current'], ['chain.go', 161, 'At'], ['snapshot.go', 135, 'DecodeSnapshot']] },
        { t: 'Renew', o: 'Renew', sec: ['gate'], ph: -1,
          call: 'Renew(ctx, model.Registration) (model.Registration, error)',
          state: [['Registration', 'renewed within its hard deadline']],
          body: ['`Renew` extends the registration while it is certainly unexpired.',
            ['A cursor whose registration ended or may have expired gets a permanent `CursorExpired`.']],
          writes: ['control/lifetimes.pb'],
          watch: ['An expired registration is never revived: stop reading and pin again.'],
          src: [['pin.go', 878, 'Renew']] },
        { t: 'Release or lapse', o: 'Release(nil)', sec: ['gate'], ph: -1,
          call: 'Release(ctx, ReleaseArgs{Registration: reg}) error',
          state: [['Registration', 'CLOSED']],
          body: ['A cursor is released with a nil `Cause` and its registration is closed. Releasing it again succeeds.',
            ['A cursor that is never released lapses; a later admission or GC pass closes it.']],
          writes: ['control/lifetimes.pb'],
          watch: ['Release only after the reads it protects have stopped.'],
          src: [['pin.go', 960, 'Release']] }
      ] }
  ];

  const lcPaths = document.getElementById('lc-paths');
  const lcSteps = document.getElementById('lc-steps');
  const lcDetail = document.getElementById('lc-detail');
  const lcPrev = document.getElementById('lc-prev');
  const lcNext = document.getElementById('lc-next');
  const lcStatus = document.getElementById('lc-status');
  const lc = { path: 'writer', step: 0 };
  let stepButtons = [];

  function currentPath() {
    return PATHS.filter(function (p) { return p.id === lc.path; })[0];
  }

  function renderPaths() {
    PATHS.forEach(function (p) {
      const id = 'lc-path-' + p.id;
      const input = el('input', { type: 'radio', name: 'lc-path', id: id, value: p.id, checked: p.id === lc.path,
        on: { change: function () { if (input.checked) setPath(p.id); } } });
      lcPaths.appendChild(el('div', { class: 'path-option' }, [input, el('label', { for: id }, [
        el('span', { class: 'path-title', text: p.title }), el('span', { class: 'path-sub', text: p.sub })])]));
    });
  }

  function buildSteps() {
    clear(lcSteps);
    stepButtons = currentPath().steps.map(function (s, i) {
      const btn = el('button', { type: 'button', class: 'step-btn', on: {
        click: function () { go(i, null, true); },
        keydown: function (ev) { listKeys(ev, stepButtons); } } },
      el('span', null, [s.t, el('span', { class: 'step-owner', text: s.o })]));
      lcSteps.appendChild(el('li', null, btn));
      return btn;
    });
  }

  function syncSteps() {
    stepButtons.forEach(function (btn, i) {
      if (i === lc.step) btn.setAttribute('aria-current', 'step');
      else btn.removeAttribute('aria-current');
      btn.classList.toggle('is-done', i < lc.step);
    });
  }

  function phaseStrip(p, s) {
    const strip = el('ol', { class: 'phase-strip', 'aria-label': 'Attempt phase' });
    if (!p.phases) {
      strip.appendChild(el('li', { class: 'is-none', text: 'No attempt: a cursor has a registration only' }));
      return strip;
    }
    if (s.maybe) {
      // The stored phase depends on how the step went, so no phase is marked current.
      strip.setAttribute('aria-label', 'Attempt phase: not guaranteed');
      strip.appendChild(el('li', { class: 'phase-caption', text: 'Stored phase, depending on the path:' }));
      p.phases.forEach(function (name, i) {
        const maybe = s.maybe.indexOf(i) >= 0;
        strip.appendChild(el('li', { class: maybe ? 'is-maybe' : i < s.maybe[0] ? 'is-past' : null }, [name,
          maybe ? el('span', { class: 'visually-hidden', text: ' (possible)' }) : null]));
      });
      return strip;
    }
    if (s.ph < 0) strip.appendChild(el('li', { class: 'is-none', text: 'No attempt yet' }));
    p.phases.forEach(function (name, i) {
      const cls = i === s.ph ? 'is-now' : i < s.ph ? 'is-past' : null;
      strip.appendChild(el('li', { class: cls, 'aria-current': i === s.ph ? 'step' : null }, [name,
        i === s.ph ? el('span', { class: 'visually-hidden', text: ' (now)' }) : null]));
    });
    return strip;
  }

  function renderStep() {
    const p = currentPath();
    const s = p.steps[lc.step];
    clear(lcDetail);
    append(lcDetail, [
      el('div', { class: 'step-meta' }, s.sec.map(function (k) {
        return el('span', { class: 'badge ' + SEC[k].cls, text: SEC[k].label });
      })),
      el('div', { class: 'detail-head' }, el('h3', { id: 'lc-detail-title', class: 'plain-title', tabindex: '-1', text: s.t })),
      el('p', { class: 'detail-path' }, el('code', { text: s.call })),
      phaseStrip(p, s),
      el('dl', { class: 'state-grid' }, s.state.map(function (r) {
        return el('div', null, [el('dt', { text: r[0] }), el('dd', null, rich(r[1]))]);
      })),
      el('div', { class: 'step-body' }, s.body.map(function (b) {
        return Array.isArray(b) ? el('ul', null, b.map(function (x) { return el('li', null, rich(x)); })) : el('p', null, rich(b));
      }))
    ]);
    if (s.writes.length) {
      append(lcDetail, [el('p', { class: 'detail-label', text: 'Writes' }),
        el('ul', { class: 'code-chips' }, s.writes.map(function (w) { return el('li', null, el('code', { text: w })); }))]);
    }
    append(lcDetail, [el('p', { class: 'detail-label', text: 'Watch out' }), bullets(s.watch, 'watch')]);
    append(lcDetail, sources(s.src));
  }

  function updateStatus() {
    const p = currentPath();
    lcStatus.textContent = p.title + ': step ' + (lc.step + 1) + ' of ' + p.steps.length + ' \u00b7 ' + p.steps[lc.step].t;
  }

  function syncNav(from) {
    const last = currentPath().steps.length - 1;
    lcPrev.disabled = lc.step === 0;
    lcNext.disabled = lc.step === last;
    if (from && from.disabled) (from === lcPrev ? lcNext : lcPrev).focus();
  }

  function go(i, from, fromList) {
    const p = currentPath();
    if (i < 0 || i >= p.steps.length) return;
    lc.step = i;
    syncSteps();
    renderStep();
    updateStatus();
    syncNav(from);
    if (fromList && narrow.matches) reveal(lcDetail, document.getElementById('lc-detail-title'));
  }

  function setPath(id) {
    lc.path = id;
    lc.step = 0;
    buildSteps();
    go(0, null, false);
  }

  lcPrev.addEventListener('click', function () { go(lc.step - 1, lcPrev, false); });
  lcNext.addEventListener('click', function () { go(lc.step + 1, lcNext, false); });

  // ---------- Resolution explorer (simulation) ----------

  const RS_GROUPS = [
    { id: 'commit', legend: '1. How did Commit end?', opts: [
      ['ack', 'Happy path: the pointer write was acknowledged and COMMITTED was recorded'],
      ['before', 'A check failed before this call sent the COMMITTING save'],
      ['lost', 'Any failure from the COMMITTING save on: the save itself, lease, recheck, refusal, the send or its reply, or recording COMMITTED after an acknowledged write']] },
    { id: 'search', legend: '2. Lease-free search of the current ancestry', opts: [
      ['absent', 'It does not show the attempt'],
      ['found', 'It publishes the attempt\u2019s snapshot'],
      ['unreadable', 'Pointer or ancestry unreadable (not permanently)']],
      skip: 'Not reached: the capability was never possibly used.' },
    { id: 'res', legend: '3. The attempt\u2019s reservation', opts: [
      ['live', 'Certainly live and naming the attempt'],
      ['uncertain', 'Not certainly expired, even inside a fence'],
      ['lapsed', 'Certainly expired, or no longer names it']],
      skip: 'Not reached: no search ran, or the search already found the publication.' },
    { id: 'fence', legend: '4. What a fence sees under a fresh pointer lease', opts: [
      ['unchanged', 'Pointer still at the base ETag'],
      ['published', 'Verified ancestry publishes the attempt'],
      ['child', 'The base\u2019s sole child is another snapshot'],
      ['chain', 'More than one snapshot succeeded the base'],
      ['unavailable', 'The paired section could not complete']],
      skip: 'Not reached: no fence completes its reservation check.' }
  ];
  const RS_DEFAULT = { commit: 'lost', search: 'absent', res: 'live', fence: 'unchanged' };
  const rs = Object.assign({}, RS_DEFAULT);
  const rsForm = document.getElementById('rs-form');
  const rsResult = document.getElementById('rs-result');
  const rsStatus = document.getElementById('rs-status');
  const rsSets = new Map();
  const NEVER = 'Treat a timeout as an abort, or repeat the work under a new idempotency key.';

  function rsEnabled(id) {
    if (id === 'commit') return true;
    if (rs.commit !== 'lost') return false;
    if (id === 'search') return true;
    if (rs.search === 'found') return false;
    if (id === 'res') return true;
    return rs.res === 'lapsed';
  }

  function renderResolverForm() {
    RS_GROUPS.forEach(function (g) {
      const list = el('div', { class: 'choice-list' });
      g.opts.forEach(function (o) {
        list.appendChild(el('label', { class: 'choice' }, [
          el('input', { type: 'radio', name: 'rs-' + g.id, value: o[0], checked: rs[g.id] === o[0],
            on: { change: function (ev) { if (ev.target.checked) { rs[g.id] = o[0]; resolve(true); } } } }),
          el('span', { text: o[1] })]));
      });
      const note = g.skip ? el('p', { class: 'skip-note', id: 'rs-skip-' + g.id, hidden: true, text: g.skip }) : null;
      const fs = el('fieldset', { class: 'field-group', id: 'rs-' + g.id, 'aria-describedby': note ? note.id : null },
        [el('legend', { text: g.legend }), list, note]);
      rsSets.set(g.id, { fs: fs, note: note });
      rsForm.appendChild(fs);
    });
    rsForm.appendChild(el('button', { type: 'button', class: 'btn btn-quiet', id: 'rs-reset', text: 'Reset explorer',
      on: { click: function () {
        Object.assign(rs, RS_DEFAULT);
        rsForm.querySelectorAll('input[type=radio]').forEach(function (r) { r.checked = rs[r.name.slice(3)] === r.value; });
        resolve(true);
      } } }));
  }

  function fenced(outcome, extra) {
    return 'The fence saves `TERMINAL` / `' + outcome + '` with `fence_evidence`' + (extra || '') +
      ', then closes the registration if it was still open; a failed close only logs a warning and never negates the outcome.';
  }

  function indeterminate(trace, next, status) {
    return { tone: 'bad', title: 'Indeterminate', sub: 'Nothing yet proves which way the conditional write went.', trace: trace,
      facts: [['Returned', '`Indeterminate{Evidence}`: the capability\u2019s proposal'],
        ['Error', 'Retryable `IndeterminateCommit`, with the cause kept as text only. If the caller\u2019s context ended, its context error instead. (A failed resolution read or a permanent evidence error is returned as itself, still with no verified outcome.)'],
        ['status.pb', 'No terminal outcome has been verified. If `Commit`\u2019s own `COMMITTING` save failed, it may or may not have applied, so the stored phase may be `PREPARED` or `COMMITTING`. ' + status + ' Reread it rather than assume it.'],
        ['Next', next]] };
  }

  function rsCompute() {
    const t = [];
    if (rs.commit === 'ack') {
      t.push('Gate checks pass; the attempt is saved `COMMITTING` with its capability.',
        'The pointer lease is acquired with the capability\u2019s lease ID: its only use.',
        'Under that lease: the pointer is exactly the base, the credential re-authenticates, execute and publisher authorization recheck.',
        'The proposal\u2019s pointer bytes are sent If-Match the base ETag, and the write is acknowledged.',
        '`COMMITTED` is saved with `commit_ack` and the result expiry, then the registration is closed. (Had that save failed, the outcome would go to resolution: the third choice.)');
      return { tone: 'ok', title: 'Committed', sub: 'The happy path: the acknowledged pointer write is the publication, and recording it succeeded.', trace: t,
        facts: [['Returned', '`Committed{Snapshot, Sequence, Result}`'], ['Error', 'None'],
          ['status.pb', '`TERMINAL` / `COMMITTED` with `commit_ack`'],
          ['Next', 'The reservation is still held: call `ReleaseReservation`. A later `Reserve` of this transaction is a permanent `AlreadyExists`.']] };
    }
    if (rs.commit === 'before') {
      t.push('`Commit` reloads its inputs, then a check fails before `COMMITTING` is saved: for example the registration or reservation may have expired, a tombstone covers the output, or a recovery authorization is not certainly in force.',
        'The capability was never used, so this call cannot have published anything.',
        '`Commit` returns the error with a zero result.');
      return { tone: 'neutral', title: 'Error, not an outcome', sub: 'Nothing was sent; the attempt stays prepared.', trace: t,
        facts: [['Returned', 'Zero `TransactionResult`'],
          ['Error', 'The failed check, e.g. a permanent `PreconditionFailed` when the registration or reservation was lost'],
          ['status.pb', 'Not written by this call: still `PREPARED` unless another call moved it'],
          ['Next', 'A retried `Commit` checks everything again. To give up, `ReleaseReservation` or `Release` with a `Cause` fences the attempt; with the pointer still at the base it ends `DEFINITIVELY_UNCOMMITTED`.']] };
    }
    t.push('The `COMMITTING` save was sent; from here the capability may have been used. If that save itself failed, it may or may not have applied.',
      'A step fails, so `Commit` resolves the attempt instead of retrying it (`committing` \u2192 `resolution`).');
    if (rs.search === 'found') {
      t.push('A lease-free search reads the pointer, then the status afresh, and finds the attempt\u2019s snapshot on the verified ancestry. A found publication wins over every later failure.');
      return { tone: 'ok', title: 'Committed', sub: 'Proven by the authenticated ancestry, read-only.', trace: t,
        facts: [['Returned', '`Committed{Snapshot, Sequence, Result}`'], ['Error', 'None'],
          ['status.pb', 'Not made terminal: the search writes nothing, so it still holds the nonterminal phase it read (typically `COMMITTING`). A later fence records `COMMITTED` with `fence_evidence`.'],
          ['Next', 'Use the outcome, then `ReleaseReservation`; its fence persists the terminal status.']] };
    }
    t.push(rs.search === 'absent' ? 'The lease-free search reads the pointer and status and does not find the attempt\u2019s publication.'
      : 'The search cannot read the pointer or ancestry; a failure that is not permanent counts as absent.');
    if (rs.res === 'live') {
      t.push('`lifetimes.pb` shows this attempt\u2019s reservation certainly live. The resolver takes no lease and writes nothing.');
      return indeterminate(t, 'Poll `ResolveTransaction`, or `Lookup` with the same key (its receipt says `Pending`). The holder\u2019s `ReleaseReservation` fences and settles the attempt; otherwise a later resolution or the next `Reserve` fences it once the reservation has certainly lapsed.',
        'This lease-free, read-only resolution wrote nothing.');
    }
    if (rs.res === 'uncertain') {
      t.push('The reservation cannot be shown live, so the resolver enters a paired section with a fresh gate and pointer lease.',
        'Inside, the reservation is not certainly expired: the fence stops with `TemporaryUnavailable` before attempting any terminal save.',
        '`ocRecheck` searches once more; a publication or terminal status that landed meanwhile would still win. It finds nothing.');
      return indeterminate(t, 'Resolve again later. Once the reservation has certainly lapsed, a fence settles the attempt.',
        'The fence took leases but stopped before any terminal save.');
    }
    t.push('The reservation certainly lapsed or names another attempt. The resolver enters a paired section; its fresh pointer lease fences every earlier publication lease, which is never acquired again.');
    if (rs.fence === 'unavailable') {
      t.push('The section cannot complete (a lease, read or save failed, not permanently). Its terminal save may already have applied before the failure.',
        '`ocRecheck` searches once more. Had it read a terminal status it would conclude from it, verified; here it finds nothing it can use.');
      return indeterminate(t, 'Resolve again later. A later resolution rereads the status and verifies any terminal outcome the fence saved; otherwise a completed fence settles the attempt.',
        'It may even be `TERMINAL`: the fence\u2019s save may have applied without this resolution reading it back.');
    }
    if (rs.fence === 'chain') {
      t.push('More than one snapshot succeeded the base. Under the exclusive lane that cannot happen while this capable attempt is unresolved, so it is not proof of anything. The fence stops before any terminal save.');
      return { tone: 'bad', title: 'CorruptMetadata', sub: 'A permanent error decides: no outcome is verified.', trace: t,
        facts: [['Returned', '`Indeterminate{Evidence}` beside the error; the error decides'], ['Error', 'Permanent `CorruptMetadata`, returned as itself'],
          ['status.pb', 'Not made terminal by this resolution'], ['Next', 'Stop and investigate the stored records.']] };
    }
    if (rs.fence === 'unchanged') {
      t.push('Under the fresh lease the pointer ETag is still the base\u2019s.', fenced('DEFINITIVELY_UNCOMMITTED', ' and the reason \u201cthe attempt lost its publication reservation\u201d'));
      return { tone: 'neutral', title: 'Uncommitted', sub: 'Proven: the pointer never left the base.', trace: t,
        facts: [['Returned', '`Uncommitted{Reason: TemporaryUnavailable}`'], ['Error', 'None'],
          ['status.pb', '`TERMINAL` / `DEFINITIVELY_UNCOMMITTED`'],
          ['Next', 'A new attempt of the same transaction, under the same key, may be reserved.']] };
    }
    if (rs.fence === 'published') {
      t.push('The verified ancestry publishes the attempt: it landed after the search, or the search could not read it.', fenced('COMMITTED', ' and a result expiry of the observation time plus `ResultPayload`'));
      return { tone: 'ok', title: 'Committed', sub: 'Proven by the fence\u2019s evidence.', trace: t,
        facts: [['Returned', '`Committed{Snapshot, Sequence, Result}`'], ['Error', 'None'],
          ['status.pb', '`TERMINAL` / `COMMITTED` with `fence_evidence`'], ['Next', 'Use the outcome.']] };
    }
    t.push('The base\u2019s sole child is another snapshot that does not publish this attempt.', fenced('CONFLICTED'));
    return { tone: 'warn', title: 'Conflicted', sub: 'Proven: another publication succeeded the base.', trace: t,
      facts: [['Returned', '`Conflicted{Current}`'], ['Error', 'None'], ['status.pb', '`TERMINAL` / `CONFLICTED`'],
        ['Next', 'Retrying needs full execution on a fresh base.']] };
  }

  function resolve(announce) {
    RS_GROUPS.forEach(function (g) {
      const on = rsEnabled(g.id);
      const set = rsSets.get(g.id);
      set.fs.disabled = !on;
      if (set.note) set.note.hidden = on;
    });
    const r = rsCompute();
    clear(rsResult);
    append(rsResult, [
      el('h3', { id: 'rs-result-title', text: 'What the caller sees' }),
      el('div', { class: 'verdict tone-' + r.tone + (announce ? ' is-new' : '') }, [
        el('p', { class: 'verdict-title', text: r.title }), el('p', { class: 'verdict-sub', text: r.sub })]),
      el('p', { class: 'detail-label', text: 'What happened' }),
      el('ol', { class: 'trace' }, r.trace.map(function (x) { return el('li', null, rich(x)); })),
      el('dl', { class: 'facts' }, r.facts.concat([['Never', NEVER]]).map(function (f) {
        return el('div', { class: f[0] === 'Never' ? 'fact-never' : null }, [el('dt', { text: f[0] }), el('dd', null, rich(f[1]))]);
      }))
    ]);
    append(rsResult, sources([['commit.go', 148, 'committing'], ['outcome.go', 285, 'ocLive'], ['outcome.go', 367, 'fence'], ['fence.go', 198, 'fence']]));
    if (announce) rsStatus.textContent = 'Result: ' + r.title + '. ' + plain(r.facts[1][1]);
  }

  // ---------- GC eligibility simulator (simulation) ----------

  const SETTLE = 2;
  const GC_KINDS = [
    ['table', 'Managed table object under an attempt\u2019s output'],
    ['result', 'Result payload that its terminal attempt records'],
    ['failed', 'Result payload of a failed attempt that records no result']
  ];
  const GC_RANGES = [
    { k: 'mid', label: 'Server time estimate', min: 0, max: 120 },
    { k: 'unc', label: 'Clock uncertainty (+/-)', min: 0, max: 15 },
    { k: 'mod', label: 'Listed ModifiedAt', min: 0, max: 120 },
    { k: 'grace', label: 'OrphanGrace', min: 0, max: 60 },
    { k: 'exp', label: 'Recorded result ExpiresAt', min: 0, max: 120, only: 'result' },
    { k: 'upd', label: 'Terminal UpdatedAt', min: 0, max: 120, only: 'failed' },
    { k: 'proof', label: 'Fence ObservedAt', min: 0, max: 120, only: 'failed' },
    { k: 'ret', label: 'Collecting Store\u2019s current ResultPayload', min: 0, max: 90, only: 'failed' }
  ];
  const GC_DEFAULT = { kind: 'table', evidence: 'verified', outcome: 'uncommitted', frozen: false, prefix: false,
    buried: false, mid: 90, unc: 2, mod: 20, grace: 30, exp: 60, upd: 30, proof: 28, ret: 40 };
  const GC_PRESETS = [
    { id: 'orphan', label: 'Settled orphan', set: {} },
    { id: 'recent', label: 'Written too recently', set: { mod: 70 } },
    { id: 'clock', label: 'Uncertain clock', set: { mid: 58, unc: 10 } },
    { id: 'prefix', label: 'Protected prefix', set: { prefix: true } },
    { id: 'committed', label: 'Expired committed result', set: { kind: 'result' } },
    { id: 'failed', label: 'Failed result still retained', set: { kind: 'failed', ret: 70 } },
    { id: 'corrupt', label: 'Terminal before its proof', set: { kind: 'failed', proof: 35 } }
  ];
  const OUTCOME_NAME = { uncommitted: 'DEFINITIVELY_UNCOMMITTED', conflicted: 'CONFLICTED', readfailed: 'READ_FAILED' };
  const MARK = { pass: 'Pass', fail: 'Fail', corrupt: 'Corrupt', skip: 'Skip', assumed: 'Assumed' };

  const gc = Object.assign({}, GC_DEFAULT);
  let gcPreset = 'orphan';
  const gcResult = document.getElementById('gc-result');
  const gcStatus = document.getElementById('gc-status');
  const gcPresetBox = document.getElementById('gc-presets');
  const gcKindBox = document.getElementById('gc-kind');
  const gcEvidence = document.getElementById('gc-evidence');
  const gcOutcome = document.getElementById('gc-outcome');
  const gcEvidenceGroup = document.getElementById('gc-evidence-group');
  const gcOutcomeField = document.getElementById('gc-outcome-field');
  const GC_CHECKS = ['frozen', 'prefix', 'buried'];
  const gcRanges = {};

  function renderGcForm() {
    GC_PRESETS.forEach(function (p) {
      gcPresetBox.appendChild(el('button', { type: 'button', class: 'chip', 'data-preset': p.id, 'aria-pressed': 'false',
        text: p.label, on: { click: function () { applyGc(Object.assign({}, GC_DEFAULT, p.set), p.id); } } }));
    });
    GC_KINDS.forEach(function (k) {
      gcKindBox.appendChild(el('label', { class: 'choice' }, [
        el('input', { type: 'radio', name: 'gc-kind', value: k[0], checked: gc.kind === k[0],
          on: { change: function (ev) { if (ev.target.checked) { gc.kind = k[0]; gcChanged(true); } } } }),
        el('span', { text: k[1] })]));
    });
    const box = document.getElementById('gc-ranges');
    GC_RANGES.forEach(function (r) {
      const id = 'gc-' + r.k;
      const label = el('label', { for: id, text: r.label });
      const out = el('output', { id: id + '-out', for: id });
      const input = el('input', { type: 'range', id: id, min: r.min, max: r.max, step: 1, value: gc[r.k],
        on: { input: function () { gc[r.k] = Number(input.value); gcChanged(false); }, change: function () { gcChanged(true); } } });
      const field = el('div', { class: 'range-field', id: 'gc-field-' + r.k }, [el('div', { class: 'range-top' }, [label, out]), input]);
      gcRanges[r.k] = { input: input, out: out, field: field, label: label };
      box.appendChild(field);
    });
    gcEvidence.addEventListener('change', function () { gc.evidence = gcEvidence.value; gcChanged(true); });
    gcOutcome.addEventListener('change', function () { gc.outcome = gcOutcome.value; gcChanged(true); });
    GC_CHECKS.forEach(function (k) {
      const box2 = document.getElementById('gc-' + k);
      box2.addEventListener('change', function () { gc[k] = box2.checked; gcChanged(true); });
    });
    document.getElementById('gc-reset').addEventListener('click', function () { applyGc(Object.assign({}, GC_DEFAULT), 'orphan'); });
  }

  function applyGc(state, preset) {
    Object.assign(gc, state);
    gcPreset = preset;
    syncGcForm();
    gcUpdate(true);
  }

  function gcChanged(announce) {
    gcPreset = null;
    syncGcForm();
    gcUpdate(announce);
  }

  function syncGcForm() {
    gcPresetBox.querySelectorAll('.chip').forEach(function (c) {
      c.setAttribute('aria-pressed', String(c.getAttribute('data-preset') === gcPreset));
    });
    gcKindBox.querySelectorAll('input').forEach(function (r) { r.checked = r.value === gc.kind; });
    gcEvidence.value = gc.evidence;
    gcOutcome.value = gc.outcome;
    GC_CHECKS.forEach(function (k) { document.getElementById('gc-' + k).checked = gc[k]; });
    gcEvidenceGroup.hidden = gc.kind === 'table';
    gcOutcomeField.hidden = gc.kind !== 'failed';
    const admission = gc.outcome === 'admission';
    GC_RANGES.forEach(function (r) {
      const f = gcRanges[r.k];
      if (Number(f.input.value) !== gc[r.k]) f.input.value = gc[r.k];
      f.out.textContent = String(gc[r.k]);
      f.field.hidden = Boolean(r.only) && (r.only !== gc.kind || (r.only === 'failed' && admission));
    });
    gcRanges.proof.label.textContent = gc.outcome === 'readfailed' ? 'Read stop StoppedAt' : 'Fence ObservedAt';
  }

  function gcCompute() {
    const lo = gc.mid - gc.unc;
    const settled = gc.mod + SETTLE + gc.grace;
    const items = [{ st: 'assumed', text: 'The pass lists the candidate itself: the nominated digest and size, with an ETag and a `ModifiedAt`.' }];
    let corrupt = false;
    let held = false;
    let unreadable = false;
    let expires = null;
    if (gc.kind === 'table') {
      items.push({ st: 'skip', text: 'No attempt evidence needed: only a result payload depends on its attempt\u2019s terminal status.' });
    } else if (gc.evidence === 'unavailable') {
      held = unreadable = true;
      items.push({ st: 'fail', text: 'Its identity, status or evidence cannot be read now (`TemporaryUnavailable`): the payload is retained this pass.' });
    } else if (gc.evidence === 'nonterminal') {
      held = true;
      items.push({ st: 'fail', text: 'The attempt is not terminal, so it may still record this payload: ineligible.' });
    } else if (gc.kind === 'failed' && gc.outcome === 'admission') {
      held = true;
      items.push({ st: 'fail', text: '`ADMISSION_FAILED` is not an outcome that abandons a payload: ineligible.' });
    } else if (gc.evidence === 'invalid') {
      corrupt = true;
      items.push({ st: 'corrupt', text: 'The terminal evidence is missing or does not verify: `CorruptMetadata`.' });
    } else if (gc.kind === 'result') {
      expires = gc.exp;
      items.push({ st: 'pass', text: 'Terminal, with verified evidence, and records exactly this payload: eligible at its recorded `ExpiresAt` ' + gc.exp + '.' });
    } else if (gc.proof > gc.upd) {
      corrupt = true;
      items.push({ st: 'corrupt', text: 'Terminal `UpdatedAt` ' + gc.upd + ' precedes the evidence of its outcome at ' + gc.proof + ': `CorruptMetadata`.' });
    } else {
      expires = gc.upd + gc.ret;
      items.push({ st: 'pass', text: '`' + OUTCOME_NAME[gc.outcome] + '` verified, and its proof (' + gc.proof + ') is no later than terminal `UpdatedAt` ' + gc.upd +
        '. Expiry = `UpdatedAt` + the collecting Store\u2019s current `ResultPayload` = ' + gc.upd + ' + ' + gc.ret + ' = ' + expires + '.' });
    }
    if (corrupt) {
      items.push({ st: 'skip', text: 'Nothing else is evaluated: corruption fails the whole pass.' });
      return { items: items, lo: lo, settled: settled, expires: expires, tone: 'bad', title: 'Pass fails',
        sub: 'CorruptMetadata: FenceDeletion returns the error and seals no plan at all.' };
    }
    if (gc.kind !== 'table') {
      if (expires === null) items.push({ st: 'skip', text: 'No expiry: the payload is not eligible.' });
      else if (lo > expires) items.push({ st: 'pass', text: 'The server time certainly passed the expiry: Lo ' + lo + ' is after ' + expires + '.' });
      else {
        held = true;
        items.push({ st: 'fail', text: 'The server time has not certainly passed the expiry: Lo ' + lo + ' is not after ' + expires + '.' });
      }
    }
    const hits = [];
    if (gc.frozen) hits.push('a frozen root\u2019s closure names it');
    if (gc.prefix) hits.push('it lies under a protected output prefix');
    if (gc.buried) hits.push('a sealed plan already holds it');
    if (hits.length) {
      held = true;
      items.push({ st: 'fail', text: 'Protected: ' + hits.join('; ') + '.' });
    } else {
      items.push({ st: 'pass', text: 'Outside every frozen closure, protected output prefix and sealed plan.' });
    }
    const sum = '`ModifiedAt` ' + gc.mod + ' + margin ' + SETTLE + ' + `OrphanGrace` ' + gc.grace + ' = ' + settled;
    if (lo > settled) items.push({ st: 'pass', text: 'Settled: Lo ' + lo + ' is after ' + sum + '.' });
    else {
      held = true;
      items.push({ st: 'fail', text: 'Not certainly settled: Lo ' + lo + ' is not after ' + sum + '.' });
    }
    const r = { items: items, lo: lo, settled: settled, expires: expires };
    if (unreadable) return Object.assign(r, { tone: 'warn', title: 'Retained', sub: 'Unreadable evidence keeps the payload this pass; other candidates may still seal.' });
    if (held) return Object.assign(r, { tone: 'warn', title: 'Retained', sub: 'Not sealed this pass. A pass with no collectible candidate fails with PreconditionFailed.' });
    return Object.assign(r, { tone: 'ok', title: 'Sealable', sub: 'It may join the sealed plan, which tombstones its name permanently. CompleteDeletion deletes it later, If-Match the sealed ETag.' });
  }

  function gcTimeline(r) {
    const hi = gc.mid + gc.unc;
    const proof = gc.kind === 'failed' && gc.outcome !== 'admission';
    const pts = [gc.mod, r.settled, hi];
    if (r.expires !== null) pts.push(r.expires);
    if (proof) pts.push(gc.proof);
    const max = Math.max(120, Math.ceil(Math.max.apply(null, pts) / 40) * 40);
    function pos(x) { return (Math.max(0, x) / max * 100).toFixed(2) + '%'; }
    const marks = [['tl-mod', gc.mod], ['tl-settle', r.settled]];
    if (r.expires !== null) marks.push(['tl-expiry', r.expires]);
    if (proof) marks.push(['tl-proof', gc.proof]);
    marks.push(['tl-lo', r.lo]);
    const band = 'left: ' + pos(r.lo) + '; width: ' + ((hi - Math.max(0, r.lo)) / max * 100).toFixed(2) + '%';
    const line = el('div', { class: 'timeline', 'aria-hidden': 'true' }, [
      el('div', { class: 'tl-axis' }), el('div', { class: 'tl-band', style: band })].concat(
      marks.map(function (m) { return el('div', { class: 'tl-mark ' + m[0], style: 'left: ' + pos(m[1]) }); }),
      [el('div', { class: 'tl-ticks' }, [0, 1, 2, 3, 4].map(function (i) { return el('span', { text: String(max * i / 4) }); }))]));
    const legend = [['sw-mod', '`ModifiedAt` ' + gc.mod], ['sw-settle', 'Settled only after ' + r.settled]];
    if (r.expires !== null) legend.push(['sw-expiry', 'Payload expiry ' + r.expires]);
    if (proof) legend.push(['sw-proof', (gc.outcome === 'readfailed' ? 'Read stop ' : 'Fence observation ') + gc.proof]);
    legend.push(['sw-lo', 'Server time interval ' + r.lo + ' to ' + hi + '; only its lower bound Lo counts']);
    return [line, el('ul', { class: 'tl-legend' }, legend.map(function (l) {
      return el('li', null, [el('span', { class: 'sw ' + l[0], 'aria-hidden': 'true' }), el('span', null, rich(l[1]))]);
    }))];
  }

  function gcUpdate(announce) {
    const r = gcCompute();
    clear(gcResult);
    append(gcResult, [
      el('h3', { id: 'gc-result-title', text: 'Eligibility verdict' }),
      el('div', { class: 'verdict tone-' + r.tone + (announce ? ' is-new' : '') }, [
        el('p', { class: 'verdict-title', text: r.title }), el('p', { class: 'verdict-sub', text: r.sub })]),
      el('p', { class: 'detail-label', text: 'Rules, in the order the pass applies them' }),
      el('ul', { class: 'checklist' }, r.items.map(function (it) {
        return el('li', { class: 'is-' + it.st }, [el('span', { class: 'mark', text: MARK[it.st] }), el('span', null, rich(it.text))]);
      })),
      el('p', { class: 'hint', text: 'The real check stops at the first rule that fails; the simulator shows every rule so you can see them together.' }),
      el('p', { class: 'detail-label', text: 'Timeline (toy minutes)' })
    ].concat(gcTimeline(r), sources([['gc.go', 71, 'FenceDeletion'], ['gc.go', 421, 'expiry'], ['gc.go', 470, 'abandoned'],
      ['gc.go', 763, 'collectible'], ['clock.go', 16, 'dateQuantum'], ['catalog.go', 36, 'Retention']])));
    if (announce) gcStatus.textContent = 'Verdict: ' + r.title + '. ' + r.sub;
  }

  // ---------- API and concept explorer (curated) ----------

  const API_GROUPS = [
    { id: 'wiring', label: 'Wiring' },
    { id: 'reads', label: 'Reads and pins' },
    { id: 'tx', label: 'Transactions' },
    { id: 'lanes', label: 'Lanes and lifetimes' },
    { id: 'outcomes', label: 'Outcomes' },
    { id: 'gc', label: 'GC and tombstones' },
    { id: 'records', label: 'Stored records' },
    { id: 'concepts', label: 'Concepts' }
  ];

  // n name, k kind, g group, s summary, w watch-outs, src sources, r related entries, x extra search words.
  const API = [
    { n: 'New', k: 'func', g: 'wiring', s: 'Validates `NewArgs` and attaches to the scope\u2019s control dispatcher. It performs no Blob I/O; an unbootstrapped catalog rejects everything but `Bootstrap`.',
      w: ['Every `NewArgs` field is required; nothing has a permissive default.'], src: [['catalog.go', 357, 'New']], r: ['NewArgs', 'Store', 'ControlDispatcher', 'Bootstrap'] },
    { n: 'NewArgs', k: 'struct', g: 'wiring', s: 'Blob store, capacity limits and timing policy: `Readers` and `Writers` bound live registrations, `PublicationQueue` bounds local lane waiters, plus `PairedSection`, `MaximumLifetime`, `PublicationWait`, `ClockPolicy`, `Retention` and `Dependencies`.',
      w: ['`PairedSection` must certainly end before the nonrenewed 15 s gate lease does.'], src: [['catalog.go', 264, 'NewArgs'], ['catalog.go', 283, 'PairedSection']], r: ['New', 'Retention', 'ClockPolicy', 'Dependencies'], x: 'capacity limits budget' },
    { n: 'Store', k: 'struct', g: 'wiring', s: 'Implements `Repository` over Blob storage. It holds no authority across calls: each operation rereads the mutable records that decide it (pointer, status, lifetimes) and reuses only immutable records it already verified, after an identity check.',
      w: ['Its caches (verified chain head, generation records, snapshot links, tombstone index, history frontiers) only save work; they are never the authority.'], src: [['catalog.go', 322, 'Store']], r: ['Repository', 'Close', 'New'], x: 'cache authority' },
    { n: 'Catalog', k: 'interface', g: 'wiring', s: 'The authenticated catalog surface: `Current`, `At`, `Commit` and `ResolveTransaction`.',
      src: [['catalog.go', 233, 'Catalog']], r: ['Repository', 'Current', 'Commit', 'ResolveTransaction'] },
    { n: 'Repository', k: 'interface', g: 'wiring', s: 'Extends `Catalog` with bootstrap, durable admission, lanes, lifetime protection, read completion, lookup and deletion-fenced GC.',
      src: [['catalog.go', 241, 'Repository']], r: ['Catalog', 'Store'] },
    { n: 'Close', k: 'method', g: 'wiring', s: 'Stops new operations, waits for running ones, then closes the control client once.',
      w: ['It aborts nothing: holders still release their registrations and reservations, which otherwise expire.'], src: [['catalog.go', 407, 'Close']], r: ['Release', 'ReleaseReservation'] },
    { n: 'Dependencies', k: 'struct', g: 'wiring', s: 'The trusted providers the catalog requires: `Signatures`, `Access`, `Publishers`, `Closure` and `Control`. None has a permissive default.',
      w: ['`service/authorize.Access` is the production `Access`; the other providers are satisfied only by in-package fakes in tests. Production providers are not part of this package.'], src: [['dependencies.go', 12, 'Dependencies'], ['dependencies.go', 69, 'AccessChecker'], ['dependencies.go', 144, 'ClosureResolver']],
      r: ['ControlDispatcher', 'Fake-backed evidence'], x: 'policy provider signature publisher closure resolver' },
    { n: 'ControlDispatcher', k: 'interface', g: 'wiring', s: 'The crash-recoverable dispatch domain that owns every write to the catalog\u2019s counted control prefixes. The catalog never writes control state any other way; its client admits nothing until shared recovery completes.',
      w: ['Only the in-package test harness implements it today.'], src: [['control.go', 34, 'ControlDispatcher'], ['control.go', 85, 'ControlClient']], r: ['Dependencies', 'Fake-backed evidence'], x: 'control write budget growth' },
    { n: 'ClockPolicy', k: 'struct', g: 'wiring', s: 'Bounds what the Store may conclude about the Blob server\u2019s clock. It never compares local wall time with server time; it calibrates an interval from a Date header and the local monotonic round trip.',
      w: ['Values a test assumes are not production defaults.'], src: [['clock.go', 25, 'ClockPolicy'], ['clock.go', 31, 'ServerTimeError']], r: ['Server time interval', 'Retention'], x: 'uncertainty date header monotonic' },
    { n: 'Retention', k: 'struct', g: 'wiring', s: '`History` is the time-travel window, `ResultPayload` how long a result payload is kept, and `OrphanGrace` the minimum age before GC considers an unreferenced object.',
      w: ['A failed attempt\u2019s abandoned payload expires at its terminal `UpdatedAt` plus the collecting Store\u2019s current `ResultPayload`.'], src: [['catalog.go', 36, 'Retention']], r: ['FenceDeletion', 'ClockPolicy'], x: 'history orphan grace expiry' },
    { n: 'Scope', k: 'struct', g: 'wiring', s: 'The Azure account, container and Blob-name prefix. It must match the Store\u2019s container and prefix.',
      w: ['The account is a trusted composition precondition bound into identities and authorizations; the Store cannot observe it.'], src: [['catalog.go', 28, 'Scope']], r: ['Identify'], x: 'azure account container prefix' },

    { n: 'Bootstrap', k: 'method', g: 'reads', s: 'Creates the empty genesis catalog that an uploaded genesis authorization and generation record authorize. Never implied by `New` or `Current`; it never resets or overwrites a catalog.',
      w: ['An existing pointer is only recognized: the same genesis is returned, any other pointer is `AlreadyExists`.', 'An unresolved pointer create is `IndeterminateCommit`; the pointer may still appear.', 'Recognizing a genesis is not quorum activation, which remains the cluster\u2019s.'],
      src: [['bootstrap.go', 43, 'Bootstrap'], ['catalog.go', 69, 'GenesisArgs']], r: ['CurrentRecord', 'Current'], x: 'genesis generation authorization' },
    { n: 'Current', k: 'method', g: 'reads', s: 'Returns the authenticated current `View`: the pointer, its ETag and the snapshot it names, checked against each other.',
      src: [['chain.go', 148, 'Current'], ['catalog.go', 19, 'View']], r: ['At', 'Pin', 'CurrentRecord'], x: 'view etag' },
    { n: 'At', k: 'method', g: 'reads', s: 'Returns a snapshot on the authenticated current catalog\u2019s committed ancestry.',
      w: ['It is a read, not a pin: it protects nothing from garbage collection.'], src: [['chain.go', 161, 'At']], r: ['Current', 'Pin'], x: 'ancestry history time travel' },
    { n: 'Pin', k: 'method', g: 'reads', s: 'Admits a lifetime registration on an authenticated snapshot. Outside the gate it authenticates, selects the root, authorizes and resolves the data closure; in a gate-only section it checks tombstones and an unchanged pointer, writes the roots manifest and any intent, and persists the registration.',
      w: ['A durable read\u2019s attempt is allocated here; a writer\u2019s comes from its held reservation.', 'Renew it with `Renew`; end it with `Release` only after its I/O has stopped.'],
      src: [['pin.go', 71, 'Pin'], ['catalog.go', 137, 'PinArgs'], ['catalog.go', 161, 'Pinned']], r: ['PinKind', 'Renew', 'Release', 'Paired section'], x: 'registration roots closure cursor' },
    { n: 'PinKind', k: 'type', g: 'reads', s: '`PinCursor` is a reader without an attempt, `PinDurableRead` a read-only attempt that `Pin` allocates, and `PinWriter` the reserved attempt of a publication.',
      src: [['catalog.go', 122, 'PinKind']], r: ['Pin', 'Reserve'], x: 'PinCursor PinDurableRead PinWriter' },
    { n: 'Renew', k: 'method', g: 'reads', s: 'Extends a live registration of this process within its original hard deadline, only while it certainly has not expired and no sweep tombstones a name under its output prefixes.',
      w: ['An expired registration is never revived: the holder stops its I/O and pins again.'], src: [['pin.go', 878, 'Renew']], r: ['Pin', 'Release'] },
    { n: 'Release', k: 'method', g: 'reads', s: 'Ends a registration after its holder stopped every read, write and delivery it protects. A cursor is closed; an unfinished durable read fails with `Cause`; an unfinished writer is fenced and resolved, recording `Cause` if it did not publish.',
      w: ['Releasing an ended registration again succeeds.'], src: [['pin.go', 960, 'Release'], ['catalog.go', 167, 'ReleaseArgs']], r: ['Pin', 'Fence'], x: 'cause stop' },
    { n: 'CompleteRead', k: 'method', g: 'reads', s: 'Records a durable read\u2019s bounded result, then in a gate-only section saves the attempt `READ_COMPLETE` at its pinned base with the result\u2019s expiry and closes the registration.',
      w: ['Completing the same read again returns its verified receipt.'], src: [['read.go', 31, 'CompleteRead']], r: ['Pin', 'Receipt'], x: 'durable read result' },

    { n: 'Identify', k: 'method', g: 'tx', s: 'Durably binds a frozen command to its transaction identity. The same request digest returns the existing identity and its active or latest attempt; another digest is `IdempotencyMismatch`.',
      w: ['It holds no gate. The admitted deadline must be certainly ahead of the server and is capped at `MaximumLifetime`.'], src: [['identify.go', 26, 'Identify'], ['catalog.go', 91, 'Identity']], r: ['Model ID types', 'Reserve', 'Lookup'], x: 'idempotency key digest deadline' },
    { n: 'Reserve', k: 'method', g: 'tx', s: 'Reserves the exclusive publication lane for a new attempt. It waits at most `PublicationWait` for the lane lease, then in a paired section fences and resolves any previous attempt, allocates the new one and installs the reservation.',
      w: ['Nothing renews or releases a ticket automatically.'], src: [['lane.go', 20, 'Reserve'], ['catalog.go', 112, 'ReserveArgs']], r: ['PublicationTicket', 'RenewReservation', 'ReleaseReservation'], x: 'lane exclusive' },
    { n: 'RecordUpload', k: 'method', g: 'tx', s: 'Records the exact typed object a writer\u2019s attempt intends to upload, before any byte is sent. It must lie strictly beneath an output prefix of the still-executing attempt.',
      w: ['It holds no gate. `Prepare` and prepared `Commit` check the individual intent for every listed table output. Neither checks the uploaded payload here.'], src: [['upload.go', 34, 'RecordUpload']], r: ['Prepare', 'Commit'], x: 'upload intent output prefix' },
    { n: 'Prepare', k: 'method', g: 'tx', s: 'Persists the attempt\u2019s publication proposal (result, candidate snapshot, proposal record) and saves it `PREPARED` with its publication capability in a gate-only section.',
      w: ['Preparing proves nothing about publication. Preparing the same candidate again returns the stored proposal.'], src: [['prepare.go', 34, 'Prepare'], ['catalog.go', 182, 'PreparedArgs']], r: ['PreparedProposal', 'Commit', 'Publication capability'], x: 'proposal candidate validation inventory' },
    { n: 'Commit', k: 'method', g: 'tx', s: 'Installs a prepared proposal as the current pointer in one paired section: saves `COMMITTING`, uses the capability\u2019s lease ID once, rechecks everything and replaces the pointer If-Match the base ETag.',
      w: ['From the `COMMITTING` save on, a failure is resolved, not retried. Any verified outcome is returned as proven; otherwise the result is `Indeterminate`, usually with a retryable `IndeterminateCommit`, or with the caller\u2019s context error, or with the resolution\u2019s own error such as a permanent `CorruptMetadata`.'], src: [['commit.go', 37, 'Commit'], ['commit.go', 338, 'publish']], r: ['ResolveTransaction', 'Indeterminate', 'Paired section', 'Publication capability'], x: 'CAS conditional write if-match publish' },
    { n: 'PreparedProposal', k: 'struct', g: 'tx', s: 'A prepared writer attempt\u2019s proposal, which `Commit` installs. Publication and resolution decide the outcome.',
      src: [['model.go', 501, 'PreparedProposal']], r: ['Prepare', 'ProposalRecord'] },
    { n: 'Lookup', k: 'method', g: 'tx', s: 'Returns a transaction\u2019s durable outcome by idempotency key: a verified outcome, or `Pending` while unresolved. It never starts or admits execution and never resets a deadline.',
      w: ['An unknown key is `NotFound`, which does not prove a delayed admission cannot still arrive.', 'Asking for result rows returns the receipt with a permanent `UnsupportedOperation` until the result expires; rows are never returned.'],
      src: [['lookup.go', 26, 'Lookup'], ['catalog.go', 219, 'LookupArgs']], r: ['Receipt', 'ResolveTransaction', 'Identify'], x: 'idempotency key receipt' },

    { n: 'PublicationTicket', k: 'struct', g: 'lanes', s: 'This process\u2019s handle on its lane reservation for one attempt, with a hard `Deadline`.',
      w: ['`ExpiresAt` is a holder-local instant, not a server time; `RenewReservation` recomputes it.'], src: [['model.go', 477, 'PublicationTicket']], r: ['Reserve', 'RenewReservation', 'ReleaseReservation'], x: 'holder incarnation' },
    { n: 'RenewReservation', k: 'method', g: 'lanes', s: 'Renews a held ticket\u2019s lane lease and then its reservation, never past the hard deadline.',
      w: ['A lost or certainly expired ticket cannot be renewed.'], src: [['lane.go', 254, 'RenewReservation']], r: ['PublicationTicket', 'ReleaseReservation'] },
    { n: 'ReleaseReservation', k: 'method', g: 'lanes', s: 'Ends a held ticket: in a paired section it fences and resolves the reserved attempt if not terminal, removes the reservation and releases the lane.',
      w: ['A ticket no longer held was released or lost; the next reservation resolves its attempt.'], src: [['lane.go', 374, 'ReleaseReservation']], r: ['Fence', 'Reserve'] },
    { n: 'Registration', k: 'struct', g: 'lanes', s: 'This process\u2019s handle on one lifetime registration, which protects pinned roots and output prefixes while it stays live.',
      w: ['The handle alone does not prove liveness.'], src: [['model.go', 447, 'Registration'], ['storage.proto', 568, 'Registration']], r: ['Pin', 'Renew', 'LifetimesRecord'], x: 'lifetime protection' },
    { n: 'Paired section', k: 'concept', g: 'lanes', s: 'The 15 s nonrenewed lifetime gate plus a fresh 60 s lease on `current.pb`. Gate-only sections hold just the gate. Commit, fences and sealing need the pair.',
      w: ['A fresh pointer lease fences every earlier one, so a stale capability can never be used again.'], src: [['io.go', 425, 'enter'], ['io.go', 21, 'gateLease'], ['io.go', 23, 'pointerLease']], r: ['Commit', 'Fence', 'FenceDeletion'], x: 'gate lease lock' },

    { n: 'ResolveTransaction', k: 'method', g: 'outcomes', s: 'Returns a publication transaction\u2019s durable outcome: a verified terminal outcome, `Committed` when the ancestry already publishes it, or, once its reservation has certainly lapsed, the result of a fence.',
      w: ['An unresolved attempt returns `Indeterminate`, usually with a retryable `IndeterminateCommit`, or with the caller\u2019s context error if its context ended. A failed status read or a permanent evidence error is returned as itself.',
        'A read-only proof of `Committed` writes nothing: the stored status stays nonterminal until a fence saves it.'], src: [['outcome.go', 23, 'ResolveTransaction'], ['outcome.go', 285, 'ocLive']], r: ['Fence', 'TransactionResult', 'Lookup'], x: 'resolution' },
    { n: 'TransactionResult', k: 'union', g: 'outcomes', s: 'A generated union of `Committed`, `Uncommitted`, `Conflicted` and `Indeterminate`.',
      src: [['model.go', 21, 'TransactionResult']], r: ['Committed', 'Uncommitted', 'Conflicted', 'Indeterminate'] },
    { n: 'Committed', k: 'struct', g: 'outcomes', s: 'The attempt\u2019s snapshot is on the authenticated ancestry, or its retained commit evidence verifies.',
      src: [['model.go', 365, 'Committed']], r: ['TransactionResult', 'Commit'] },
    { n: 'Uncommitted', k: 'struct', g: 'outcomes', s: 'Proven never published, for example after failed admission or a fence at an unchanged pointer. A new attempt may be authorized.',
      src: [['model.go', 377, 'Uncommitted']], r: ['TransactionResult', 'Fence'] },
    { n: 'Conflicted', k: 'struct', g: 'outcomes', s: 'Proven uncommitted, and another publication consumed its base. `Current` is the snapshot the fence found.',
      w: ['Retrying requires full execution on a fresh base.'], src: [['model.go', 384, 'Conflicted']], r: ['TransactionResult', 'Fence'] },
    { n: 'Indeterminate', k: 'struct', g: 'outcomes', s: 'Not yet decided. `Evidence` references the capability\u2019s proposal.',
      w: ['Poll or look it up; never repeat the work under another idempotency key, and never read a timeout as an abort.'], src: [['model.go', 391, 'Indeterminate'], ['outcome.go', 91, 'unresolvedError']], r: ['ResolveTransaction', 'Lookup'], x: 'timeout retry unknown' },
    { n: 'Receipt', k: 'struct', g: 'outcomes', s: 'A transaction\u2019s execution state: `Pending`, `ReadComplete` or `PublicationComplete`. A `Lookup` receipt has no rows or read tables.',
      w: ['`Expired` is true only when the server time certainly passed the result\u2019s expiry.'], src: [['model.go', 414, 'Receipt']], r: ['Lookup', 'CompleteRead'], x: 'Pending ReadComplete PublicationComplete' },
    { n: 'Fence', k: 'concept', g: 'outcomes', s: 'Under a fresh pointer lease, verify the ancestry: published \u2192 `COMMITTED`; pointer still at the base \u2192 `DEFINITIVELY_UNCOMMITTED`; the base\u2019s sole child is another snapshot \u2192 `CONFLICTED`. Anything else is corruption.',
      w: ['`ResolveTransaction` fences only once the reservation has certainly lapsed; `ReleaseReservation`, a writer\u2019s `Release` and the next `Reserve` fence from their own sections.'], src: [['fence.go', 198, 'fence'], ['outcome.go', 311, 'ocFence']], r: ['ResolveTransaction', 'Paired section'], x: 'fence evidence' },

    { n: 'FenceDeletion', k: 'method', g: 'gc', s: 'Runs one GC pass under the 60 s worker lease: freezes everything that may still need an object, and seals a plan of the nominated candidates proven outside it, settled and, for payloads, expired. It deletes nothing.',
      w: ['No collectible candidate is `PreconditionFailed`.', 'Unreadable payload evidence retains the payload; invalid evidence fails the pass.'], src: [['gc.go', 71, 'FenceDeletion'], ['gc.go', 763, 'collectible']], r: ['CompleteDeletion', 'DeletionFence', 'Retention', 'Tombstones'], x: 'sweep seal orphan grace' },
    { n: 'CompleteDeletion', k: 'method', g: 'gc', s: 'Deletes a sealed plan\u2019s candidates If-Match the sealed ETag, renewing the worker lease before each delete, then records the plan complete.',
      w: ['Already gone is complete; another ETag is corruption. A failure leaves the plan sealed to resume.'], src: [['gc.go', 141, 'CompleteDeletion']], r: ['SealedDeletions', 'Tombstones'] },
    { n: 'SealedDeletions', k: 'method', g: 'gc', s: 'Lists sealed plans that are not complete, in registry order, for recovery after a crash.',
      src: [['gc.go', 100, 'SealedDeletions']], r: ['CompleteDeletion', 'DeletionFence'] },
    { n: 'DeletionFence', k: 'struct', g: 'gc', s: 'A sealed set of objects authorized for conditional deletion: a sealed sweep plan.',
      src: [['catalog.go', 211, 'DeletionFence']], r: ['FenceDeletion', 'SweepRecord'] },
    { n: 'Tombstones', k: 'concept', g: 'gc', s: 'Every sealed plan\u2019s candidates are permanently tombstoned: the registry never drops a sweep reference, and pins, renewals, prepares, commits and read completions refuse tombstoned names.',
      src: [['tombstone.go', 36, 'tombstoned'], ['tombstone.go', 148, 'buried']], r: ['SweepRecord', 'FenceDeletion'], x: 'buried sweep permanent' },

    { n: 'CurrentRecord', k: 'message', g: 'records', s: '`catalog/current.pb`: the genesis or published pointer to the current snapshot. Replacing it If-Match is publication.',
      src: [['storage.proto', 165, 'CurrentRecord'], ['model.go', 225, 'CurrentPointer']], r: ['SnapshotRecord', 'Commit'], x: 'pointer current.pb' },
    { n: 'SnapshotRecord', k: 'message', g: 'records', s: 'An immutable snapshot, hash-linked to its parent. `EncodeSnapshot` and `DecodeSnapshot` are its strict version-one codec.',
      w: ['Decoding verifies the SHA-256 before anything else; locations inside scope are the caller\u2019s check.'], src: [['storage.proto', 213, 'SnapshotRecord'], ['snapshot.go', 75, 'EncodeSnapshot'], ['snapshot.go', 135, 'DecodeSnapshot']], r: ['CurrentRecord'], x: 'codec encode decode' },
    { n: 'StatusRecord', k: 'message', g: 'records', s: 'The mutable `status.pb` of a transaction, holding one `AttemptStatus` per attempt; each matches exactly one documented phase/outcome row.',
      w: ['`EXECUTING`, `STOPPING`, `RESOLVING` and stored `INDETERMINATE` are accepted when read but never written by the current runtime.'], src: [['storage.proto', 369, 'StatusRecord'], ['storage.proto', 351, 'AttemptStatus']], r: ['IntentRecord', 'Fence'], x: 'phase outcome attempt' },
    { n: 'IntentRecord', k: 'message', g: 'records', s: 'An attempt\u2019s immutable intent: its base and base ETag, registration, roots manifest, effective read and write sets, output prefixes and absolute deadline.',
      src: [['storage.proto', 393, 'IntentRecord']], r: ['StatusRecord', 'ProposalRecord'] },
    { n: 'ProposalRecord', k: 'message', g: 'records', s: 'An attempt\u2019s proposal, holding the exact `CurrentRecord` bytes every install or retry writes unchanged.',
      src: [['storage.proto', 519, 'ProposalRecord'], ['storage.proto', 275, 'PublicationCapability']], r: ['Publication capability', 'PreparedProposal'] },
    { n: 'LifetimesRecord', k: 'message', g: 'records', s: '`control/lifetimes.pb`: the registry of registrations, the lane reservation and sweep references, changed by CAS under the gate.',
      src: [['storage.proto', 610, 'LifetimesRecord'], ['storage.proto', 583, 'Reservation']], r: ['Registration', 'Tombstones'], x: 'registry lifetimes.pb' },
    { n: 'SweepRecord', k: 'message', g: 'records', s: 'An immutable sweep plan with its candidate and root manifests.',
      src: [['storage.proto', 769, 'SweepRecord'], ['storage.proto', 762, 'CandidatesRecord']], r: ['DeletionFence', 'Tombstones'] },

    { n: 'Publication capability', k: 'concept', g: 'concepts', s: 'A prepared proposal plus the one publication lease ID that may install it. The lease is acquired only after the attempt is durably `COMMITTING`, and only once.',
      src: [['storage.proto', 275, 'PublicationCapability'], ['commit.go', 338, 'publish']], r: ['Commit', 'Prepare', 'Paired section'], x: 'lease consumed' },
    { n: 'Server time interval', k: 'concept', g: 'concepts', s: 'Time decisions use an interval `[Lo, Hi]` that certainly contains the server clock. Expiry needs `Lo` after the deadline; liveness needs `Hi` before it.',
      w: ['`Registration.ExpiresAt` and `PublicationTicket.ExpiresAt` are holder-local stop instants on this process\u2019s clock, not server timestamps. The `Incarnation` UUID only identifies the process those handles belong to.'], src: [['clock.go', 153, 'serverInterval'], ['clock.go', 16, 'dateQuantum']], r: ['ClockPolicy', 'FenceDeletion'], x: 'clock uncertainty' },
    { n: 'Model ID types', k: 'concept', g: 'concepts', s: '`TableID`, `SnapshotID`, `RegistrationID` and `GenerationID` are distinct types over `uuid.UUID`; the zero ID is the nil UUID and means none, and `String()` gives canonical lowercase text, or "" for zero. `TransactionID` stays a string: a hex SHA-256 of scope, principal and idempotency key. `AttemptID` is `uint64`; `NodeID` is a string.',
      w: ['`Digest` is `[32]byte`, and an all-zero `Digest` is valid, not absent.',
        'Stored UUID text is parsed strictly and never normalized: an uppercase, braced or nil UUID in a record is corrupt metadata.'], src: [['model.go', 27, 'TableID'], ['model.go', 35, 'TransactionID'], ['model.go', 53, 'Digest']], r: ['Identify'], x: 'uuid string digest nil zero' },
    { n: 'Fake-backed evidence', k: 'concept', g: 'concepts', s: '`make test-catalog` runs the runtime against an in-package fake Blob, fake policy providers and a control harness. That is contract evidence only.',
      w: ['It makes no live Azure, production provider, cross-host clock or multi-process claim.'], src: [['PLAN.md', 728, 'make test-catalog']], r: ['Dependencies', 'ControlDispatcher'], x: 'test azure acceptance' }
  ];

  const API_BY_NAME = new Map(API.map(function (t) { return [t.n, t]; }));
  const API_GROUP_LABEL = new Map(API_GROUPS.map(function (g) { return [g.id, g.label]; }));
  API.forEach(function (t) {
    t.w = t.w || [];
    t.r = (t.r || []).filter(function (r) {
      if (API_BY_NAME.has(r)) return true;
      console.error('catalog guide: unknown related entry ' + r + ' in ' + t.n);
      return false;
    });
    const parts = [t.n, t.k, t.s, API_GROUP_LABEL.get(t.g), t.x || ''].concat(t.w, t.src.map(function (x) { return x[0] + ' ' + x[2]; }));
    t.h = plain(parts.join(' ')).toLowerCase();
  });

  const api = { query: '', group: 'all', sel: 'Commit' };
  const apiSearch = document.getElementById('api-search');
  const apiClear = document.getElementById('api-clear');
  const apiFilters = document.getElementById('api-filters');
  const apiCount = document.getElementById('api-count');
  const apiResults = document.getElementById('api-results');
  const apiDetail = document.getElementById('api-detail');
  const apiChips = new Map();
  const apiItems = new Map();

  function apiTokens() {
    return api.query.toLowerCase().split(/\s+/).filter(Boolean);
  }

  // highlight wraps every token occurrence in <mark> while keeping all text as text nodes.
  function highlight(text, toks) {
    const frag = document.createDocumentFragment();
    const lower = text.toLowerCase();
    const ranges = [];
    toks.forEach(function (x) {
      let i = lower.indexOf(x);
      while (i >= 0) { ranges.push([i, i + x.length]); i = lower.indexOf(x, i + x.length); }
    });
    ranges.sort(function (a, b) { return a[0] - b[0]; });
    let at = 0;
    ranges.forEach(function (r) {
      if (r[1] <= at) return;
      const start = Math.max(r[0], at);
      if (start > at) frag.appendChild(document.createTextNode(text.slice(at, start)));
      frag.appendChild(el('mark', { text: text.slice(start, r[1]) }));
      at = r[1];
    });
    if (at < text.length) frag.appendChild(document.createTextNode(text.slice(at)));
    return frag;
  }

  function renderFilters() {
    [{ id: 'all', label: 'All' }].concat(API_GROUPS).forEach(function (g) {
      const count = el('span', { class: 'count' });
      const chip = el('button', { type: 'button', class: 'chip', 'aria-pressed': String(g.id === api.group),
        on: { click: function () { setGroup(g.id); } } }, [g.label + ' ', count]);
      apiChips.set(g.id, { chip: chip, count: count });
      apiFilters.appendChild(chip);
    });
  }

  function setGroup(id) {
    api.group = id;
    apiChips.forEach(function (v, key) { v.chip.setAttribute('aria-pressed', String(key === id)); });
    renderResults();
  }

  function renderResults() {
    const toks = apiTokens();
    const hits = API.filter(function (t) { return toks.every(function (x) { return t.h.indexOf(x) >= 0; }); });
    apiChips.get('all').count.textContent = String(hits.length);
    API_GROUPS.forEach(function (g) {
      apiChips.get(g.id).count.textContent = String(hits.filter(function (t) { return t.g === g.id; }).length);
    });
    const shown = api.group === 'all' ? hits : hits.filter(function (t) { return t.g === api.group; });
    clear(apiResults);
    apiItems.clear();
    if (!shown.length) {
      apiResults.appendChild(el('p', { class: 'empty' }, api.query
        ? ['No entry matches ', el('q', { text: api.query }), api.group === 'all' ? '.' : ' in ' + API_GROUP_LABEL.get(api.group) + '.']
        : 'No entries in this area.'));
    }
    API_GROUPS.forEach(function (g) {
      const inGroup = shown.filter(function (t) { return t.g === g.id; });
      if (!inGroup.length) return;
      const list = el('ul', { class: 'result-list' });
      inGroup.forEach(function (t) {
        const btn = el('button', { type: 'button', class: 'type-item', 'data-name': t.n,
          on: { click: function () { selectApi(t.n, 'item'); },
            keydown: function (ev) { listKeys(ev, Array.from(apiItems.values())); } } }, [
          el('span', { class: 'type-item-top' }, [el('span', { class: 'type-item-name' }, highlight(t.n, toks)),
            el('span', { class: 'type-item-kind', text: t.k })]),
          el('span', { class: 'type-item-sum' }, highlight(plain(t.s), toks))]);
        if (t.n === api.sel) btn.setAttribute('aria-current', 'true');
        apiItems.set(t.n, btn);
        list.appendChild(el('li', null, btn));
      });
      apiResults.appendChild(el('div', { class: 'result-group' }, [el('h3', { text: g.label }), list]));
    });
    let msg = shown.length + ' of ' + API.length + ' entries';
    if (api.query) msg += ' match "' + api.query + '"';
    if (api.group !== 'all') msg += ' in ' + API_GROUP_LABEL.get(api.group);
    apiCount.textContent = msg + '.';
  }

  function selectApi(name, how) {
    if (!API_BY_NAME.has(name)) return;
    api.sel = name;
    if (!apiItems.has(name)) {
      api.query = '';
      apiSearch.value = '';
      setGroup('all');
    }
    apiItems.forEach(function (btn, key) {
      if (key === name) btn.setAttribute('aria-current', 'true');
      else btn.removeAttribute('aria-current');
    });
    renderApiDetail();
    if (how) focusIn(apiDetail, document.getElementById('api-detail-title'), how === 'jump');
  }

  function renderApiDetail() {
    const t = API_BY_NAME.get(api.sel);
    clear(apiDetail);
    append(apiDetail, [
      el('div', { class: 'detail-head' }, [el('h3', { id: 'api-detail-title', tabindex: '-1', text: t.n }),
        el('span', { class: 'badge badge-kind', text: t.k })]),
      el('p', { class: 'detail-path', text: API_GROUP_LABEL.get(t.g) }),
      el('p', { class: 'detail-summary' }, rich(t.s))
    ]);
    if (t.w.length) append(apiDetail, [el('p', { class: 'detail-label', text: 'Watch out' }), bullets(t.w, 'watch')]);
    append(apiDetail, sources(t.src));
    if (t.r.length) {
      append(apiDetail, [el('p', { class: 'detail-label', text: 'Related' }),
        el('ul', { class: 'type-chips' }, t.r.map(function (r) {
          return el('li', null, el('button', { type: 'button', class: 'type-link', text: r,
            on: { click: function () { selectApi(r, 'jump'); } } }));
        }))]);
    }
    apiDetail.appendChild(el('div', { class: 'detail-actions' }, [
      el('button', { type: 'button', class: 'btn btn-quiet', text: 'Back to results', on: { click: function () {
        const btn = apiItems.get(api.sel);
        if (btn) reveal(btn, btn);
        else reveal(apiSearch, apiSearch);
      } } })]));
  }

  function onSearch() {
    api.query = apiSearch.value.trim().slice(0, 80);
    renderResults();
  }

  // ---------- Global wiring ----------

  apiSearch.addEventListener('input', onSearch);
  apiSearch.addEventListener('keydown', function (ev) {
    if (ev.key === 'Escape' && apiSearch.value) {
      ev.preventDefault();
      apiSearch.value = '';
      onSearch();
    }
  });
  apiClear.addEventListener('click', function () {
    apiSearch.value = '';
    onSearch();
    apiSearch.focus();
  });

  document.addEventListener('keydown', function (ev) {
    if (ev.key !== '/' || ev.ctrlKey || ev.metaKey || ev.altKey || ev.defaultPrevented) return;
    const t = ev.target;
    if (t && (t.isContentEditable || /^(INPUT|TEXTAREA|SELECT)$/.test(t.tagName))) return;
    ev.preventDefault();
    apiSearch.focus();
    apiSearch.select();
  });

  renderLayoutTree();
  selectLayout('current', false);
  renderPaths();
  setPath('writer');
  renderResolverForm();
  resolve(false);
  renderGcForm();
  syncGcForm();
  gcUpdate(false);
  renderFilters();
  renderResults();
  renderApiDetail();
})();
