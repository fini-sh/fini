<script setup lang="ts">
import { computed, onUnmounted, ref } from "vue";
import { isOverdue, useQuestStore, type Quest, type QuestPlacement } from "../../stores/quest";
import { localDateStr } from "../../utils/date";
import QuestListItem from "./QuestListItem.vue";

const props = defineProps<{
  quests: Quest[];
  /** When true, a person can move the rows by drag-and-drop (the active lists). */
  reorderable?: boolean;
}>();

const store = useQuestStore();

// Accordion: only one row can be expanded at a time, so this is owned by the list, not the item.
const expandedId = ref<string | null>(null);

function toggle(id: string) {
  expandedId.value = expandedId.value === id ? null : id;
}

const LONG_PRESS_MS = 350;
const CONTEXT_MENU_MS = 1000;
const MOVE_SLOP_PX = 8;
const MOUSE_POINTER = "mouse";

interface Press {
  id: string;
  pointerId: number;
  pointerType: string;
  target: EventTarget | null;
  x: number;
  y: number;
  openMenu?: () => void;
  timer: number | null;
  endTime: number | null;
}

/** The row that moves, and the index it has in the list now. */
interface Drag {
  id: string;
  index: number;
}

const drag = ref<Drag | null>(null);
let press: Press | null = null;
let preventClick = false;
let menuPress: Press | null = null;
const rowElements = new Map<string, HTMLElement>();

/** The quests as the list shows them: during a drag, the moved row is at its new index. */
const renderLists = computed(() => ({
  rows: rowsWithDrag(props.quests, drag.value),
}));

function rowsWithDrag(quests: Quest[], state: Drag | null): Quest[] {
  if (!state) return quests;
  const id = store.questId(state.id);
  const moved = quests.find((quest) => quest.id === id);
  if (!moved) return quests;
  const rows = quests.filter((quest) => quest.id !== id);
  rows.splice(state.index, 0, moved);
  return rows;
}

function rowElement(id: string) {
  return (element: unknown) => {
    if (element instanceof HTMLElement) rowElements.set(id, element);
    else rowElements.delete(id);
  };
}

function rowClass(quest: Quest): string {
  return drag.value && store.questId(drag.value.id) === quest.id ? "quest-row quest-row-dragging" : "quest-row";
}

function onPointerDownCapture(event: PointerEvent) {
  if (event.isPrimary) menuPress = null;
  if (!press) preventClick = false;
}

function onPointerDown(quest: Quest, { event, openMenu }: { event: PointerEvent; openMenu?: () => void }) {
  if (!store.ready || press || !event.isPrimary || event.button !== 0) return;
  const checkbox = !openMenu && event.pointerType !== MOUSE_POINTER;
  if (!openMenu && !props.reorderable && !checkbox) return;
  press = {
    id: quest.id, pointerId: event.pointerId, pointerType: event.pointerType, target: event.currentTarget,
    x: event.clientX, y: event.clientY, openMenu, endTime: null,
    timer: openMenu || props.reorderable ? window.setTimeout(startHold, LONG_PRESS_MS) : null,
  };
  if (checkbox) menuPress = press;
  window.addEventListener("pointermove", onPointerMove);
  window.addEventListener("pointerup", onPointerUp);
  window.addEventListener("pointercancel", onPointerCancel);
  window.addEventListener("blur", stopListening);
  if (checkbox && props.reorderable) window.addEventListener("touchmove", blockScroll, { passive: false });
}

function startHold() {
  if (!store.ready) { stopListening(); return; }
  if (!press) return;
  if (press.openMenu) {
    preventClick = true;
    menuPress = press;
    press.openMenu();
    return;
  }
  if (!props.reorderable) return;
  const id = store.questId(press.id);
  const index = props.quests.findIndex((quest) => quest.id === id);
  if (index !== -1) {
    preventClick = true;
    drag.value = { id: press.id, index };
  }
}

function onPointerMove(event: PointerEvent) {
  if (event.pointerId !== press?.pointerId) return;
  if (drag.value) {
    moveDrag(event.clientY);
  } else if (!preventClick && Math.hypot(event.clientX - press.x, event.clientY - press.y) > MOVE_SLOP_PX) {
    stopListening();
  }
}

/** Puts the moved row at the index of the row under the pointer. */
function moveDrag(clientY: number) {
  const state = drag.value;
  if (!state) return;
  const rows = renderLists.value.rows;
  const index = rows.findIndex((quest) => {
    const rect = rowElements.get(store.questKey(quest))?.getBoundingClientRect();
    return !!rect && clientY >= rect.top && clientY <= rect.bottom;
  });
  if (index !== -1 && index !== state.index) drag.value = { ...state, index };
}

function onPointerUp(event: PointerEvent) {
  if (event.pointerId !== press?.pointerId) return;
  const state = drag.value;
  stopListening();
  if (state) void dropRow(state);
}

/** The move of a drop: before the row after the moved row, or after the row
 * before it. The neighbour is in the same part of the list (overdue or not)
 * as the moved row: a key next to a row of the other part does not keep the
 * place, because overdue quests stay first. */
function placementAt(rows: Quest[], index: number): QuestPlacement | null {
  const today = localDateStr(new Date());
  const overdue = isOverdue(rows[index], today);
  const samePart = (quest: Quest | undefined): quest is Quest =>
    !!quest && isOverdue(quest, today) === overdue;
  const next = rows[index + 1];
  if (samePart(next)) return { before: next.id };
  const previous = rows[index - 1];
  return samePart(previous) ? { after: previous.id } : null;
}

async function dropRow(state: Drag) {
  if (!store.ready) return;
  const from = props.quests.findIndex((quest) => quest.id === store.questId(state.id));
  if (from === -1) return;
  const placement = placementAt(rowsWithDrag(props.quests, state), state.index);
  if (from === state.index || !placement) return;
  await store.moveQuest(state.id, placement);
}

function onKeyDownCapture(event: KeyboardEvent) {
  if (event.key === "ContextMenu" || (event.shiftKey && event.key === "F10")) menuPress = null;
}

function onContextMenuCapture(event: MouseEvent) {
  // The system can send this event after pointerup or pointercancel.
  if (menuPress?.target && event.composedPath().includes(menuPress.target)
    && (menuPress.endTime === null || performance.now() - menuPress.endTime < CONTEXT_MENU_MS)
    && (!(event instanceof PointerEvent)
      || (event.pointerId === menuPress.pointerId && event.pointerType === menuPress.pointerType))) {
    event.preventDefault();
    event.stopPropagation();
    return;
  }
  if (press?.timer != null) preventClick = true;
  stopListening();
}

function onClickCapture(event: MouseEvent) {
  if (!preventClick || event.detail === 0) return;
  preventClick = false;
  event.stopPropagation();
  event.preventDefault();
}

function blockScroll(event: TouchEvent) {
  if (drag.value) event.preventDefault();
}

function onPointerCancel(event: PointerEvent) {
  if (event.pointerId === press?.pointerId) stopListening();
}

function stopListening() {
  if (press) {
    if (press.timer !== null) window.clearTimeout(press.timer);
    press.endTime = performance.now();
  }
  press = null;
  drag.value = null;
  window.removeEventListener("pointermove", onPointerMove);
  window.removeEventListener("pointerup", onPointerUp);
  window.removeEventListener("pointercancel", onPointerCancel);
  window.removeEventListener("blur", stopListening);
  window.removeEventListener("touchmove", blockScroll);
}

onUnmounted(stopListening);
</script>

<template>
  <ul
    class="flex flex-col gap-1"
    @pointerdown.capture="onPointerDownCapture"
    @keydown.capture="onKeyDownCapture"
    @contextmenu.capture="onContextMenuCapture"
    @click.capture="onClickCapture"
  >
    <li
      v-for="quest in renderLists.rows"
      :key="store.questKey(quest)"
      :ref="rowElement(store.questKey(quest))"
      :class="rowClass(quest)"
    >
      <QuestListItem
        :quest="quest"
        :expanded="expandedId === store.questKey(quest)"
        @press="onPointerDown(quest, $event)"
        @toggle="toggle(store.questKey(quest))"
      />
    </li>
  </ul>
</template>

<style scoped>
.quest-row {
  list-style: none;
  -webkit-touch-callout: none;
}

.quest-row-dragging {
  opacity: 0.85;
  box-shadow: 0 4px 12px rgb(0 0 0 / 0.2);
  border-radius: var(--radius-box, 0.5rem);
  position: relative;
  z-index: 1;
}
</style>
