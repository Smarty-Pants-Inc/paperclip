import { useState, type FormEvent } from "react";
import { KeyRound, LoaderCircle } from "lucide-react";
import { AuthApiError, authApi } from "@/api/auth";
import { Button } from "@/components/ui/button";
import { Checkbox } from "@/components/ui/checkbox";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { describeError } from "@/api/errors";

export const MIN_PASSWORD_LENGTH = 8;

/** A plain sentence for a failed change-password request. */
export function changePasswordErrorMessage(error: unknown): string {
  if (error instanceof AuthApiError) {
    if (error.code === "INVALID_PASSWORD") return "That isn't your current password.";
    if (error.code === "PASSWORD_TOO_SHORT") return `Use at least ${MIN_PASSWORD_LENGTH} characters.`;
  }
  return describeError(error).body;
}

/**
 * Change the signed-in person's password through the auth library's own
 * `POST /api/auth/change-password`. Shown only where the app owns sign-in.
 */
export function ChangePasswordSection() {
  const [currentPassword, setCurrentPassword] = useState("");
  const [newPassword, setNewPassword] = useState("");
  const [confirmPassword, setConfirmPassword] = useState("");
  const [revokeOtherSessions, setRevokeOtherSessions] = useState(false);
  const [pending, setPending] = useState(false);
  const [result, setResult] = useState<{ kind: "success" | "error"; message: string } | null>(null);

  // Every completed submit (a rejection or a validation exit too) leaves no password in the fields or in state.
  function clearPasswords() {
    setCurrentPassword("");
    setNewPassword("");
    setConfirmPassword("");
  }

  async function submit(event: FormEvent) {
    event.preventDefault();
    if (pending) return;
    if (newPassword.length < MIN_PASSWORD_LENGTH) {
      clearPasswords();
      setResult({ kind: "error", message: `Use at least ${MIN_PASSWORD_LENGTH} characters.` });
      return;
    }
    if (newPassword !== confirmPassword) {
      clearPasswords();
      setResult({ kind: "error", message: "The new passwords don't match." });
      return;
    }
    setPending(true);
    setResult(null);
    try {
      await authApi.changePassword({ currentPassword, newPassword, revokeOtherSessions });
      setRevokeOtherSessions(false);
      setResult({ kind: "success", message: "Password changed." });
    } catch (error) {
      setResult({ kind: "error", message: changePasswordErrorMessage(error) });
    } finally {
      clearPasswords();
      setPending(false);
    }
  }

  return (
    <form
      className="min-w-0 max-w-md space-y-4"
      onSubmit={submit}
      aria-labelledby="change-password-heading"
      data-testid="change-password-form"
    >
      <div className="flex items-center gap-2">
        <KeyRound className="size-4 text-muted-foreground" />
        <h2 id="change-password-heading" className="text-base font-semibold">Change password</h2>
      </div>
      <div className="space-y-2">
        <Label htmlFor="current-password">Current password</Label>
        <Input
          id="current-password"
          type="password"
          autoComplete="current-password"
          value={currentPassword}
          onChange={(event) => setCurrentPassword(event.target.value)}
          required
          disabled={pending}
        />
      </div>
      <div className="space-y-2">
        <Label htmlFor="new-password">New password</Label>
        <Input
          id="new-password"
          type="password"
          autoComplete="new-password"
          value={newPassword}
          onChange={(event) => setNewPassword(event.target.value)}
          required
          disabled={pending}
        />
      </div>
      <div className="space-y-2">
        <Label htmlFor="confirm-new-password">Confirm new password</Label>
        <Input
          id="confirm-new-password"
          type="password"
          autoComplete="new-password"
          value={confirmPassword}
          onChange={(event) => setConfirmPassword(event.target.value)}
          required
          disabled={pending}
        />
      </div>
      <div className="flex items-center gap-2">
        <Checkbox
          id="revoke-other-sessions"
          checked={revokeOtherSessions}
          onCheckedChange={(checked) => setRevokeOtherSessions(checked === true)}
        />
        <Label htmlFor="revoke-other-sessions" className="font-normal">Sign out of my other devices</Label>
      </div>
      {result ? (
        <p
          role={result.kind === "error" ? "alert" : "status"}
          className={result.kind === "error" ? "text-sm text-destructive" : "text-sm text-emerald-600 dark:text-emerald-400"}
        >
          {result.message}
        </p>
      ) : null}
      <Button type="submit" disabled={pending || !currentPassword || !newPassword || !confirmPassword}>
        {pending ? <LoaderCircle className="size-4 animate-spin" /> : null}
        Change password
      </Button>
    </form>
  );
}
