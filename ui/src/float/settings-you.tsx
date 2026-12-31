import { useRef, type ReactNode } from "react";
import { Avatar, AvatarFallback, AvatarImage } from "@/components/ui/avatar";
import { useTheme } from "@/context/ThemeContext";
import { Field, FloatButton, Group, Heading, PageTitle, Segments } from "./parts";
import "./settings-pages.css";

type Props = {
  name: string;
  onName: (value: string) => void;
  savedName: string;
  email: string;
  photo: { url: string | null; initials: string; hint: string; canUpload: boolean; uploading: boolean; removing: boolean; onFile: (file: File) => void; onRemove: () => void };
  onSave: () => void;
  busy: boolean;
  saving: boolean;
  error: string | null;
  /** Today's password form, where today shows it. */
  password: ReactNode;
  /** Today's inbox control. */
  inbox: ReactNode;
};

/** "You": your name, email and photo, one in each line, then light or dark, password and inbox. */
export function FloatYou({ name, onName, savedName, email, photo, onSave, busy, saving, error, password, inbox }: Props) {
  const { theme, setTheme } = useTheme();
  const file = useRef<HTMLInputElement>(null);
  const changed = name.trim() !== savedName;
  return (
    <div className="fl-set" data-float-set="you">
      <PageTitle title="You" />
      {error ? <p role="alert" className="fl-set-problem">{error}</p> : null}
      <form
        className="fl-set"
        onSubmit={(event) => {
          event.preventDefault();
          onSave();
        }}
      >
        <Group>
          <Field label="Name">
            <input value={name} maxLength={120} onChange={(event) => onName(event.target.value)} />
          </Field>
          <Field label="Email">
            <input value={email} readOnly aria-readonly />
          </Field>
          <div className="fl-field">
            <span>
              <Avatar size="sm">
                {photo.url ? <AvatarImage src={photo.url} alt="" thumbnailSize={64} /> : null}
                <AvatarFallback>{photo.initials}</AvatarFallback>
              </Avatar>
              Photo
            </span>
            <div className="fl-set-buttons">
              <input
                ref={file}
                type="file"
                accept="image/*"
                hidden
                aria-label="Photo"
                onChange={(event) => {
                  const chosen = event.target.files?.[0];
                  if (chosen) photo.onFile(chosen);
                  event.target.value = "";
                }}
              />
              <FloatButton onClick={() => file.current?.click()} disabled={!photo.canUpload || busy} title={photo.hint}>
                {photo.uploading ? "Uploading..." : photo.url ? "Change photo" : "Upload photo"}
              </FloatButton>
              {photo.url ? (
                <FloatButton onClick={photo.onRemove} disabled={busy}>
                  {photo.removing ? "Removing..." : "Remove"}
                </FloatButton>
              ) : null}
            </div>
          </div>
        </Group>
        <p className="fl-foot">
          Your name stands in the sidebar and beside your comments. Your email can't be changed here.
          {photo.canUpload ? null : <> {photo.hint}</>}
        </p>
        {changed ? (
          <div className="fl-set-under">
            <FloatButton kind="main" type="submit" disabled={busy || !name.trim()}>
              {saving ? "Saving..." : "Save profile"}
            </FloatButton>
          </div>
        ) : null}
      </form>
      <div>
        <Heading>Appearance</Heading>
        <Segments
          label="Appearance"
          value={theme}
          options={[{ value: "light", label: "Light" }, { value: "dark", label: "Dark" }] as const}
          onChange={setTheme}
        />
      </div>
      {password}
      {inbox}
    </div>
  );
}
