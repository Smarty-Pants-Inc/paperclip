import { useLayoutEffect, useState } from "react";
import type { Meta, StoryObj } from "@storybook/react-vite";
import { Archive, Ellipsis, FileText, Inbox, PenLine, Pin, Plus, TriangleAlert } from "lucide-react";
import { Bar, Count, Empty, Field, FloatButton, FloatMenu, FloatSheet, Foot, Group, Heading, Kind, Loading, Page, PageTitle, RoundButton, Row, Segments, UndoNote } from "@/float/parts";

type View = "all" | "answer" | "read";

function Parts() {
  // The server writes this mark on a real page.
  const [marked, setMarked] = useState(false);
  useLayoutEffect(() => {
    document.documentElement.setAttribute("data-ui-float", "");
    setMarked(true);
    return () => document.documentElement.removeAttribute("data-ui-float");
  }, []);
  const [view, setView] = useState<View>("all");
  const [sheet, setSheet] = useState(false);
  const [name, setName] = useState("");
  const [note, setNote] = useState({ id: 0, text: null as string | null });
  const setSaid = (text: string | null) => setNote(last => ({ id: last.id + 1, text }));
  if (!marked) return null;
  return (
    <Page>
      <PageTitle
        title="Online shop"
        note="Sell in three countries by spring"
        aside={
          <FloatMenu
            head="This project"
            trigger={<RoundButton label="More for this project"><Ellipsis size={20} /></RoundButton>}
            items={[
              { label: "Edit project", icon: <PenLine size={16} />, onSelect: () => setSheet(true) },
              { label: "Pin", icon: <Pin size={16} />, checked: true, onSelect: () => setSaid("Pinned") },
              { label: "Archive", icon: <Archive size={16} />, danger: true, note: "Its tasks stay where they are.", onSelect: () => setSaid("Online shop is archived") },
            ]}
          />
        }
      />
      <Bar>
        <Segments<View> label="Show" value={view} onChange={setView} options={[{ value: "all", label: "All" }, { value: "answer", label: "Needs an answer" }, { value: "read", label: "To read" }]} />
        <FloatButton onClick={() => setSheet(true)}><Plus size={16} />New task</FloatButton>
      </Bar>

      <Heading count={3}>A group of rows</Heading>
      <Group>
        <Row icon={<Kind><Inbox size={17} /></Kind>} title="Which payment provider do we use?" note="Opens in place. Online shop" end={<time>8:12 AM</time>}>
          The old one ends in March. Both others take the same cards.
        </Row>
        <Row icon={<Kind tone="problem"><TriangleAlert size={17} /></Kind>} title="Card payments fail for some buyers in Canada, and nobody knows since when" note="Leads to another page" end={<Count>2</Count>} to="/issues" />
        <Row icon={<FileText size={18} />} title="December numbers" onPress={() => setSaid("December numbers would open here")} aside={<RoundButton label="Pin December numbers" onClick={() => setSaid("Pinned")}><Pin size={16} /></RoundButton>} />
        <Row title="Owner" end="Website lead" />
      </Group>
      <Foot>A line of small text under a group.</Foot>

      <Heading>Buttons</Heading>
      <div className="flex flex-wrap gap-2">
        <FloatButton kind="main" onClick={() => setSaid("Message sent")}>Message</FloatButton>
        <FloatButton onClick={() => setSheet(true)}>Edit</FloatButton>
        <FloatButton kind="danger" onClick={() => setSaid("All work has stopped")}>Stop all work now</FloatButton>
        <FloatButton disabled>Not now</FloatButton>
        <FloatButton asChild><a href="#float">A link</a></FloatButton>
      </div>

      <Heading>On its way</Heading>
      <Loading />

      <Heading>Nothing here</Heading>
      <Group>
        <Empty picture={<Kind><Inbox size={17} /></Kind>} title="You’re all caught up" action={<FloatButton onClick={() => setView("all")}>Show all</FloatButton>}>New questions show up here.</Empty>
      </Group>

      <FloatSheet open={sheet} onOpenChange={setSheet} title="Edit project" ready={name.trim() !== ""} onDone={() => { setSheet(false); setSaid(`Saved as ${name.trim()}`); }}>
        <Group>
          <Field label="Name"><input value={name} placeholder="Online shop" onChange={(event) => setName(event.target.value)} /></Field>
          <Field label="Who decides"><select defaultValue="you"><option value="you">You</option><option value="lead">Website lead</option></select></Field>
        </Group>
        <Foot>Everybody in this project sees the name.</Foot>
      </FloatSheet>
      <UndoNote text={note.text} eventId={note.id} onUndo={() => undefined} onClose={() => setSaid(null)} />
    </Page>
  );
}

const meta = {
  id: "design-float-parts",
  title: "Design proposals/Components/Float parts",
  component: Parts,
  parameters: {
    layout: "fullscreen",
    designProposalTheme: false, // Float takes the app's own theme
    paperclip: {
      capabilities: [], home: "design-proposals", status: "proposed",
      exception: "Shared parts of the Float look, which a server switches on for itself; no screen uses them yet.",
      implementation: "production", boundary: "fixtures",
      notes: "Mounts the shipped parts from ui/src/float with made-up text. The menu, the sheet, the row that opens and the undo note work; nothing is saved. Checked for straight lines, cut-off parts and touch sizes with scripts/float-line-check.mjs.",
    },
  },
} satisfies Meta<typeof Parts>;
export default meta;
export const AllParts: StoryObj<typeof meta> = {};
