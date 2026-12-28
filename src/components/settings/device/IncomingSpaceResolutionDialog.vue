<script setup lang="ts">
import { computed, onMounted, ref, watch } from "vue";
import { useDeviceStore } from "../../../stores/device.store";
import { useSpaceSyncStore } from "../../../stores/space-sync.store";
import { useSpaceStore } from "../../../stores/space";
import { shortUuid } from "../../../utils/shortUuid";

const CREATE_NEW = "create_new";

const deviceStore = useDeviceStore();
const spaceSyncStore = useSpaceSyncStore();
const spaceStore = useSpaceStore();
const saving = ref(false);
const error = ref<string | null>(null);
const deferredKey = ref<string | null>(null);

const pendingRequests = computed(() => spaceSyncStore.listPendingSpaceSyncRequests());
const unresolvedEntries = computed(() => {
  return deviceStore.pairedDevices.flatMap((device) => {
    return spaceSyncStore.getUnresolvedCustomSpaces(device.peer_device_id).map((space) => ({
      peerDeviceId: device.peer_device_id,
      peerName: device.display_name,
      space,
    }));
  });
});

const activeDialog = computed(() => {
  for (const request of pendingRequests.value) {
    const key = `approve:${request.peer_device_id}:${request.sent_at}`;
    if (deferredKey.value === key) continue;

    const peer = deviceStore.findPairedDevice(request.peer_device_id);
    const peerName = peer?.display_name ?? shortUuid(request.peer_device_id);
    const requestedSpaceId = request.mapped_space_ids[0];
    if (!requestedSpaceId) continue;
    const customSpace = request.custom_spaces.find((space) => space.space_id === requestedSpaceId);
    const requestedSpaceName = customSpace?.name ?? spaceStore.spaces.find((space) => space.id === requestedSpaceId)?.name ?? shortUuid(requestedSpaceId);

    return {
      kind: "approve" as const,
      key,
      peerDeviceId: request.peer_device_id,
      spaceId: requestedSpaceId,
      title: "Incoming space sync request",
      message: `${peerName} wants to sync ${requestedSpaceName} with this device.`,
      incomingSpace: null,
    };
  }

  for (const entry of unresolvedEntries.value) {
    const key = `resolve:${entry.peerDeviceId}:${entry.space.space_id}`;
    if (deferredKey.value === key) continue;

    return {
      kind: "resolve" as const,
      key,
      peerDeviceId: entry.peerDeviceId,
      spaceId: entry.space.space_id,
      title: "Resolve incoming space",
      message: `${entry.peerName} shared a custom space that needs a local mapping before sync can continue.`,
      incomingSpace: entry.space,
    };
  }

  return null;
});

const activeIncomingSpace = computed(() => {
  return activeDialog.value?.kind === "resolve" ? activeDialog.value.incomingSpace : null;
});

const activeApproveSpaceCount = computed(() => {
  const dialog = activeDialog.value;
  if (!dialog || dialog.kind !== "approve") return 0;
  return 1;
});

watch(activeDialog, (next) => {
  if (next) {
    error.value = null;
  }
});

watch(
  [pendingRequests, unresolvedEntries],
  ([nextPending, nextUnresolved]) => {
    if (!deferredKey.value) return;

    const activeKeys = new Set<string>();
    for (const request of nextPending) {
      activeKeys.add(`approve:${request.peer_device_id}:${request.sent_at}`);
    }
    for (const entry of nextUnresolved) {
      activeKeys.add(`resolve:${entry.peerDeviceId}:${entry.space.space_id}`);
    }

    if (!activeKeys.has(deferredKey.value)) {
      deferredKey.value = null;
    }
  },
  { immediate: true },
);

onMounted(() => {
  void spaceStore.listSpaces();
});

function dismissDialog() {
  if (!activeDialog.value) return;
  deferredKey.value = activeDialog.value.key;
}

async function confirmDialog() {
  const dialog = activeDialog.value;
  if (!dialog) return;

  saving.value = true;
  error.value = null;

  try {
    if (dialog.kind === "approve") {
      await spaceSyncStore.acceptPendingSpaceSyncRequest(dialog.peerDeviceId, dialog.spaceId);
      await spaceStore.listSpaces();
      deferredKey.value = null;
      return;
    }

    const incomingSpace = dialog.incomingSpace;
    await spaceSyncStore.setCustomSpaceMapping(
      dialog.peerDeviceId,
      incomingSpace.space_id,
      CREATE_NEW,
      undefined,
      incomingSpace.name,
    );
    await spaceStore.listSpaces();
    deferredKey.value = null;
  } catch (err) {
    error.value = String(err);
  } finally {
    saving.value = false;
  }
}
</script>

<template>
  <Teleport to="body">
    <div
      v-if="activeDialog"
      class="fixed inset-0 z-[1200] flex items-end justify-center p-3 sm:items-center sm:p-4"
      data-testid="incoming-space-sync-dialog"
      :data-dialog-kind="activeDialog.kind"
      :data-peer-device-id="activeDialog.peerDeviceId"
      :data-space-id="activeDialog.spaceId"
      :data-space-count="activeApproveSpaceCount"
    >
      <button
        type="button"
        class="absolute inset-0 bg-black/45"
        aria-label="Close dialog"
        @click="dismissDialog"
      />

      <div class="relative w-full max-w-md rounded-xl bg-base-100 p-4 shadow-2xl">
        <h3 class="text-base font-semibold">{{ activeDialog.title }}</h3>
        <p class="mt-2 text-sm opacity-70">{{ activeDialog.message }}</p>

        <template v-if="activeIncomingSpace">
          <p class="mt-3 text-sm opacity-70">
            Incoming space: <span class="font-medium">{{ activeIncomingSpace.name }}</span>
          </p>
          <p class="font-mono text-xs opacity-60" :title="activeIncomingSpace.space_id">
            {{ shortUuid(activeIncomingSpace.space_id) }}
          </p>
        </template>

        <div v-if="error" class="mt-3 text-xs text-error">{{ error }}</div>

        <div class="mt-4 flex justify-end gap-2">
          <button class="btn btn-ghost btn-sm" @click="dismissDialog">Not now</button>
          <template v-if="activeDialog.kind === 'approve'">
            <button
              class="btn btn-primary btn-sm"
              data-testid="approve-space-sync"
              :disabled="saving"
              @click="confirmDialog"
            >
              <template v-if="saving">Saving…</template>
              <template v-else>Approve sync</template>
            </button>
          </template>
          <template v-else-if="activeIncomingSpace">
            <button
              class="btn btn-primary btn-sm"
              data-testid="approve-space-sync"
              :disabled="saving"
              @click="confirmDialog"
            >
              <template v-if="saving">Saving…</template>
              <template v-else>Create</template>
            </button>
          </template>
        </div>
      </div>
    </div>
  </Teleport>
</template>
