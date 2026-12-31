import { MoreHorizontal, Plus } from "lucide-react";
import { Avatar, AvatarFallback, AvatarImage } from "@/components/ui/avatar";
import { FloatButton, FloatMenu, Group, RoundButton, Row } from "./parts";
import "./settings-pages.css";

export type FloatPerson = {
  id: string;
  name: string;
  email: string;
  image: string | null;
  initials: string;
  role: string;
  status: string;
  canRemove: boolean;
  /** Why this person cannot be removed, as the server says it. */
  whyNot: string | null;
};

/** "People": one line for each person. Editing and removing open today's windows. */
export function FloatPeople({ people, onEdit, onRemove, onInvite }: {
  people: FloatPerson[];
  onEdit: (id: string) => void;
  onRemove: (id: string) => void;
  /** Missing where this server hides invitations. */
  onInvite?: () => void;
}) {
  return (
    <div className="fl-set">
      <Group>
        {people.length === 0 ? <div className="fl-field">No user memberships found for this organization yet.</div> : null}
        {people.map((person) => (
          <Row
            key={person.id}
            icon={
              <Avatar size="sm">
                {person.image ? <AvatarImage src={person.image} alt="" /> : null}
                <AvatarFallback>{person.initials}</AvatarFallback>
              </Avatar>
            }
            title={person.name}
            note={person.email}
            end={person.status === "active" ? person.role : `${person.role} · ${person.status.replace("_", " ")}`}
            aside={
              <FloatMenu
                trigger={<RoundButton label={`Actions for ${person.name}`}><MoreHorizontal size={16} aria-hidden /></RoundButton>}
                items={[
                  { label: "Edit", onSelect: () => onEdit(person.id) },
                  {
                    label: "Remove",
                    danger: true,
                    disabled: !person.canRemove,
                    note: person.canRemove ? undefined : person.whyNot ?? undefined,
                    onSelect: () => onRemove(person.id),
                  },
                ]}
              />
            }
          />
        ))}
      </Group>
      {onInvite ? (
        <div>
          <FloatButton onClick={onInvite}>
            <Plus size={16} aria-hidden /> Invite somebody
          </FloatButton>
        </div>
      ) : null}
    </div>
  );
}
