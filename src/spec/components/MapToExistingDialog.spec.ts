import { flushPromises, mount } from "@vue/test-utils";
import MapToExistingDialog from "../../components/MapToExistingDialog.vue";
import IncomingSpaceResolutionDialog from "../../components/settings/device/IncomingSpaceResolutionDialog.vue";
import { useSpaceSyncStore } from "../../stores/space-sync.store";

jest.mock("../../stores/device.store", () => ({
  useDeviceStore: () => ({ pairedDevices: [{ peer_device_id: "peer", display_name: "Peer" }] }),
}));

jest.mock("../../stores/space-sync.store", () => ({
  useSpaceSyncStore: jest.fn(),
}));

jest.mock("../../stores/space", () => ({
  SPACE_COLOR_CLASS: {},
  BUILTIN_SPACE_IDS: ["1", "2", "3"],
  isBuiltinSpace: (id: string) => ["1", "2", "3"].includes(id),
  useSpaceStore: () => ({ spaces, listSpaces: jest.fn().mockResolvedValue([]) }),
}));

jest.mock("../../utils/shortUuid", () => ({
  shortUuid: (id: string) => id.slice(0, 8),
}));

const spaces = [
  { id: "custom-1", name: "Work", item_order: 0, created_at: "" },
  { id: "custom-2", name: "Personal", item_order: 1, created_at: "" },
];

describe("MapToExistingDialog", () => {
  it("renders space list as radio rows", () => {
    const wrapper = mount(MapToExistingDialog, {
      props: { name: "Incoming", spaces },
      global: { stubs: { Teleport: true } },
    });

    const rows = wrapper.findAll('[role="option"]');
    expect(rows).toHaveLength(2);
    expect(rows[0].text()).toContain("Work");
    expect(rows[1].text()).toContain("Personal");
  });

  it("Map button is disabled until a space is selected", () => {
    const wrapper = mount(MapToExistingDialog, {
      props: { name: "Incoming", spaces },
      global: { stubs: { Teleport: true } },
    });

    const mapBtn = wrapper.findAll("button").find((b) => b.text().startsWith("Map"))!;
    expect(mapBtn.attributes("disabled")).toBeDefined();
  });

  it("emits confirm with selected space id when Map is clicked", async () => {
    const wrapper = mount(MapToExistingDialog, {
      props: { name: "Incoming", spaces },
      global: { stubs: { Teleport: true } },
    });

    await wrapper.findAll('[role="option"]')[0].trigger("click");
    const mapBtn = wrapper.findAll("button").find((b) => b.text().startsWith("Map"))!;
    expect(mapBtn.attributes("disabled")).toBeUndefined();
    await mapBtn.trigger("click");
    expect(wrapper.emitted("confirm")?.[0]).toEqual(["custom-1"]);
  });

  it("shows empty message when no spaces", () => {
    const wrapper = mount(MapToExistingDialog, {
      props: { name: "Incoming", spaces: [] },
      global: { stubs: { Teleport: true } },
    });

    expect(wrapper.text()).toContain("No local custom spaces");
  });
});

describe("IncomingSpaceResolutionDialog", () => {
  it("offers Create but not Map to existing for an incoming custom space", async () => {
    const setCustomSpaceMapping = jest.fn().mockResolvedValue(undefined);
    jest.mocked(useSpaceSyncStore).mockReturnValue({
      listPendingSpaceSyncRequests: () => [],
      getUnresolvedCustomSpaces: () => [{ space_id: "remote-space", name: "Remote" }],
      setCustomSpaceMapping,
    } as unknown as ReturnType<typeof useSpaceSyncStore>);
    const wrapper = mount(IncomingSpaceResolutionDialog, {
      global: { stubs: { Teleport: true } },
    });

    const labels = wrapper.findAll("button").map((button) => button.text());
    expect(labels).not.toContain("Map to existing");
    expect(labels).toContain("Not now");
    const button = wrapper.get('[data-testid="approve-space-sync"]');
    expect(button.text()).toBe("Create");
    await button.trigger("click");
    await flushPromises();
    expect(setCustomSpaceMapping).toHaveBeenCalledWith("peer", "remote-space", "create_new", undefined, "Remote");
    wrapper.unmount();
  });
});
