import { useCallback, useEffect, useMemo, useRef, useState, type ReactNode } from "react";
import { Button } from "@/components/ui/button";
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select";
import { Input } from "@/components/ui/input";
import { nextCronFires, parseCronExpression, scheduleZonedCronFires } from "../lib/cron-fires";

export type SchedulePreset = "every_minute" | "every_hour" | "every_day" | "weekdays" | "weekly" | "monthly" | "custom";

const PRESETS: { value: SchedulePreset; label: string }[] = [
  { value: "every_minute", label: "Every minute" },
  { value: "every_hour", label: "Every hour" },
  { value: "every_day", label: "Every day" },
  { value: "weekdays", label: "Weekdays" },
  { value: "weekly", label: "Weekly" },
  { value: "monthly", label: "Monthly" },
  { value: "custom", label: "Custom (cron)" },
];

const HOURS = Array.from({ length: 24 }, (_, i) => ({
  value: String(i),
  label: i === 0 ? "12 AM" : i < 12 ? `${i} AM` : i === 12 ? "12 PM" : `${i - 12} PM`,
}));

const MINUTES = Array.from({ length: 12 }, (_, i) => ({
  value: String(i * 5),
  label: String(i * 5).padStart(2, "0"),
}));

const DAYS_OF_WEEK = [
  { value: "1", label: "Mon" },
  { value: "2", label: "Tue" },
  { value: "3", label: "Wed" },
  { value: "4", label: "Thu" },
  { value: "5", label: "Fri" },
  { value: "6", label: "Sat" },
  { value: "0", label: "Sun" },
];

const DAYS_OF_MONTH = Array.from({ length: 31 }, (_, i) => ({
  value: String(i + 1),
  label: String(i + 1),
}));

function hasOption(options: Array<{ value: string }>, value: string): boolean {
  return options.some((option) => option.value === value);
}

export function parseCronToPreset(cron: string): {
  preset: SchedulePreset;
  hour: string;
  minute: string;
  dayOfWeek: string;
  dayOfMonth: string;
} {
  const defaults = { hour: "10", minute: "0", dayOfWeek: "1", dayOfMonth: "1" };

  if (!cron || !cron.trim()) {
    return { preset: "every_day", ...defaults };
  }

  const parts = cron.trim().split(/\s+/);
  if (parts.length !== 5) {
    return { preset: "custom", ...defaults };
  }

  const [min, hr, dom, month, dow] = parts;
  const selectableMinute = hasOption(MINUTES, min);
  const selectableHour = hasOption(HOURS, hr);

  // Every minute: "* * * * *"
  if (min === "*" && hr === "*" && dom === "*" && month === "*" && dow === "*") {
    return { preset: "every_minute", ...defaults };
  }

  // Every hour: "0 * * * *"
  if (hr === "*" && dom === "*" && month === "*" && dow === "*" && selectableMinute) {
    return { preset: "every_hour", ...defaults, minute: min };
  }

  // Every day: "M H * * *"
  if (dom === "*" && month === "*" && dow === "*" && selectableHour && selectableMinute) {
    return { preset: "every_day", ...defaults, hour: hr, minute: min };
  }

  // Weekdays: "M H * * 1-5"
  if (dom === "*" && month === "*" && dow === "1-5" && selectableHour && selectableMinute) {
    return { preset: "weekdays", ...defaults, hour: hr, minute: min };
  }

  // Weekly: "M H * * D" (single day)
  if (dom === "*" && month === "*" && hasOption(DAYS_OF_WEEK, dow) && selectableHour && selectableMinute) {
    return { preset: "weekly", ...defaults, hour: hr, minute: min, dayOfWeek: dow };
  }

  // Monthly: "M H D * *"
  if (month === "*" && hasOption(DAYS_OF_MONTH, dom) && dow === "*" && selectableHour && selectableMinute) {
    return { preset: "monthly", ...defaults, hour: hr, minute: min, dayOfMonth: dom };
  }

  return { preset: "custom", ...defaults };
}

export function buildCron(preset: SchedulePreset, hour: string, minute: string, dayOfWeek: string, dayOfMonth: string): string {
  switch (preset) {
    case "every_minute":
      return "* * * * *";
    case "every_hour":
      return `${minute} * * * *`;
    case "every_day":
      return `${minute} ${hour} * * *`;
    case "weekdays":
      return `${minute} ${hour} * * 1-5`;
    case "weekly":
      return `${minute} ${hour} * * ${dayOfWeek}`;
    case "monthly":
      return `${minute} ${hour} ${dayOfMonth} * *`;
    case "custom":
      return "";
  }
}

function describeSchedule(cron: string): string {
  const { preset, hour, minute, dayOfWeek, dayOfMonth } = parseCronToPreset(cron);
  const hourLabel = HOURS.find((h) => h.value === hour)?.label ?? `${hour}`;
  const timeStr = `${hourLabel.replace(/ (AM|PM)$/, "")}:${minute.padStart(2, "0")} ${hourLabel.match(/(AM|PM)$/)?.[0] ?? ""}`;

  switch (preset) {
    case "every_minute":
      return "Every minute";
    case "every_hour":
      return `Every hour at :${minute.padStart(2, "0")}`;
    case "every_day":
      return `Every day at ${timeStr}`;
    case "weekdays":
      return `Weekdays at ${timeStr}`;
    case "weekly": {
      const day = DAYS_OF_WEEK.find((d) => d.value === dayOfWeek)?.label ?? dayOfWeek;
      return `Every ${day} at ${timeStr}`;
    }
    case "monthly":
      return `Monthly on the ${dayOfMonth}${ordinalSuffix(Number(dayOfMonth))} at ${timeStr}`;
    case "custom":
      return cron || "No schedule set";
  }
}

function ordinalSuffix(n: number): string {
  const s = ["th", "st", "nd", "rd"];
  const v = n % 100;
  return s[(v - 20) % 10] || s[v] || s[0];
}

export { describeSchedule };

function getScheduleCronError(cron: string): string | null {
  const trimmed = cron.trim();
  if (!trimmed) return "Enter a 5-field cron expression.";

  const fields = trimmed.split(/\s+/);
  if (fields.length !== 5) return `Use exactly 5 fields; this has ${fields.length}.`;

  if (!parseCronExpression(trimmed)) {
    return "Cron fields must use valid numbers, ranges, lists, wildcards, or steps.";
  }
  return null;
}

const PREVIEW_UNAVAILABLE = "Valid cron. Preview unavailable for this schedule.";

function shouldSkipScheduleCronPreview(cron: string, timeZone: string): boolean {
  if (timeZone === "UTC") return false;
  const parsedCron = parseCronExpression(cron);
  // The zoned helper walks minute by minute; skip sparse previews without rejecting the cron.
  return !!parsedCron && (!parsedCron.daysOfMonthWildcard || parsedCron.months.length !== 12);
}

function getScheduleCronPreviewMessage(nextFires: Date[]): string {
  return nextFires.length > 0 ? "Valid cron." : "Valid cron, but no upcoming fires were found.";
}

export function getScheduleCronValidation(cron: string, timeZone = "UTC"): {
  valid: boolean;
  message: string;
  nextFires: Date[];
} {
  const error = getScheduleCronError(cron);
  if (error !== null) return { valid: false, message: error, nextFires: [] };
  if (shouldSkipScheduleCronPreview(cron, timeZone)) {
    return { valid: true, message: PREVIEW_UNAVAILABLE, nextFires: [] };
  }

  const nextFires = nextCronFires(cron, 3, { timeZone });
  return { valid: true, message: getScheduleCronPreviewMessage(nextFires), nextFires };
}

export function ScheduleEditor({
  value,
  onChange,
  onValidityChange,
  timeZone = "UTC",
  inline = false,
  trailing,
}: {
  value: string;
  onChange: (cron: string) => void;
  onValidityChange?: (valid: boolean) => void;
  timeZone?: string;
  /** Lay the frequency and its time controls out on one wrapping line. */
  inline?: boolean;
  /** Extra control placed after the time controls, such as a time zone picker. */
  trailing?: ReactNode;
}) {
  const parsed = useMemo(() => parseCronToPreset(value), [value]);
  const [preset, setPreset] = useState<SchedulePreset>(parsed.preset);
  const [hour, setHour] = useState(parsed.hour);
  const [minute, setMinute] = useState(parsed.minute);
  const [dayOfWeek, setDayOfWeek] = useState(parsed.dayOfWeek);
  const [dayOfMonth, setDayOfMonth] = useState(parsed.dayOfMonth);
  const [customCron, setCustomCron] = useState(preset === "custom" ? value : "");
  const customError = useMemo(
    () => (preset === "custom" ? getScheduleCronError(customCron) : null),
    [customCron, preset],
  );
  const customValid = customError === null;
  const previewCron = preset === "custom"
    ? (customValid ? customCron : null)
    : buildCron(preset, hour, minute, dayOfWeek, dayOfMonth);
  const preview = useMemo(() => {
    if (previewCron === null) return null;
    if (shouldSkipScheduleCronPreview(previewCron, timeZone)) return { kind: "unavailable" } as const;
    if (timeZone === "UTC") {
      return { kind: "utc", fires: nextCronFires(previewCron, 3, { timeZone }) } as const;
    }
    // A return to the same cron and zone after an intervening draft gets a new identity.
    return { kind: "zoned", cron: previewCron, timeZone } as const;
  }, [previewCron, timeZone]);
  const zonedRequest = preview?.kind === "zoned" ? preview : null;
  const [zonedResult, setZonedResult] = useState<{
    request: NonNullable<typeof zonedRequest>;
    fires: Date[];
  } | null>(null);

  useEffect(() => {
    onValidityChange?.(customValid);
  }, [customValid, onValidityChange, preset]);

  useEffect(() => {
    if (zonedRequest === null) return;
    return scheduleZonedCronFires(zonedRequest.cron, 3, zonedRequest.timeZone, (fires) => {
      setZonedResult({ request: zonedRequest, fires });
    });
  }, [zonedRequest]);

  const nextFires = preview?.kind === "utc"
    ? preview.fires
    : zonedResult && zonedResult.request === zonedRequest
      ? zonedResult.fires
      : null;
  const nextLabel = nextFires?.length
    ? `Next: ${nextFires.map((fire) => fire.toLocaleString(undefined, { timeZone })).join(", ")}.`
    : null;
  const customMessage = customError ?? (
    preview?.kind === "unavailable" ? PREVIEW_UNAVAILABLE
      : nextFires ? getScheduleCronPreviewMessage(nextFires)
        : "Valid cron. Finding upcoming runs…"
  );

  const emittedCron = useRef<string | null>(null);
  useEffect(() => {
    const ownChange = value === emittedCron.current;
    emittedCron.current = null;
    const p = parseCronToPreset(value);
    // A valid prefix can look like a preset. Only infer the mode on external changes.
    if (!ownChange) setPreset(p.preset);
    setHour(p.hour);
    setMinute(p.minute);
    setDayOfWeek(p.dayOfWeek);
    setDayOfMonth(p.dayOfMonth);
    if (!ownChange && p.preset === "custom") setCustomCron(value);
  }, [value]);

  const emitChange = useCallback(
    (p: SchedulePreset, h: string, m: string, dow: string, dom: string, custom: string) => {
      const cron = p === "custom" ? custom : buildCron(p, h, m, dow, dom);
      emittedCron.current = cron === value ? null : cron;
      onChange(cron);
    },
    [onChange, value],
  );

  const handlePresetChange = (newPreset: SchedulePreset) => {
    setPreset(newPreset);
    if (newPreset === "custom") {
      setCustomCron(value);
    } else {
      emitChange(newPreset, hour, minute, dayOfWeek, dayOfMonth, customCron);
    }
  };

  return (
    <div className={inline ? "flex flex-wrap items-center gap-2" : "space-y-3"}>
      <Select value={preset} onValueChange={(v) => handlePresetChange(v as SchedulePreset)}>
        <SelectTrigger className={inline ? "w-36" : "w-full"} aria-label="Schedule frequency">
          <SelectValue placeholder="Choose frequency..." />
        </SelectTrigger>
        <SelectContent>
          {PRESETS.map((p) => (
            <SelectItem key={p.value} value={p.value}>
              {p.label}
            </SelectItem>
          ))}
        </SelectContent>
      </Select>

      {preset === "custom" ? (
        <div className={inline ? "min-w-48 flex-1 space-y-1.5" : "space-y-1.5"}>
          <Input
            value={customCron}
            onChange={(e) => {
              const nextCron = e.target.value;
              setCustomCron(nextCron);
              // Report validity synchronously with the keystroke so consumers can gate
              // their submit affordance in the same render. Relying solely on the
              // effect below leaves a one-tick window where an invalid draft still
              // reads as valid to the parent.
              const valid = getScheduleCronError(nextCron) === null;
              onValidityChange?.(valid);
              if (valid) {
                emitChange("custom", hour, minute, dayOfWeek, dayOfMonth, nextCron);
              }
            }}
            placeholder="0 10 * * *"
            aria-label="Cron expression"
            aria-invalid={!customValid}
            className="font-mono text-sm"
          />
          <p className="text-xs text-muted-foreground">
            Five fields: minute hour day-of-month month day-of-week
          </p>
          <p
            className={customValid ? "text-xs text-muted-foreground" : "text-xs text-destructive"}
            aria-live="polite"
          >
            {customMessage}
            {nextLabel ? ` ${nextLabel}` : null}
          </p>
        </div>
      ) : (
        <div className={inline ? "contents" : "flex flex-wrap items-center gap-2"}>
          {preset !== "every_minute" && preset !== "every_hour" && (
            <>
              <span className="text-sm text-muted-foreground">at</span>
              <Select
                value={hour}
                onValueChange={(h) => {
                  setHour(h);
                  emitChange(preset, h, minute, dayOfWeek, dayOfMonth, customCron);
                }}
              >
                <SelectTrigger className="w-(--sz-120px)">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  {HOURS.map((h) => (
                    <SelectItem key={h.value} value={h.value}>
                      {h.label}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
              <span className="text-sm text-muted-foreground">:</span>
              <Select
                value={minute}
                onValueChange={(m) => {
                  setMinute(m);
                  emitChange(preset, hour, m, dayOfWeek, dayOfMonth, customCron);
                }}
              >
                <SelectTrigger className="w-(--sz-80px)">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  {MINUTES.map((m) => (
                    <SelectItem key={m.value} value={m.value}>
                      {m.label}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </>
          )}

          {preset === "every_hour" && (
            <>
              <span className="text-sm text-muted-foreground">at minute</span>
              <Select
                value={minute}
                onValueChange={(m) => {
                  setMinute(m);
                  emitChange(preset, hour, m, dayOfWeek, dayOfMonth, customCron);
                }}
              >
                <SelectTrigger className="w-(--sz-80px)">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  {MINUTES.map((m) => (
                    <SelectItem key={m.value} value={m.value}>
                      :{m.label}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </>
          )}

          {preset === "weekly" && (
            <>
              <span className="text-sm text-muted-foreground">on</span>
              <div className="flex gap-1">
                {DAYS_OF_WEEK.map((d) => (
                  <Button
                    key={d.value}
                    type="button"
                    variant={dayOfWeek === d.value ? "default" : "outline"}
                    size="sm"
                    className="h-7 px-2 text-xs"
                    aria-pressed={dayOfWeek === d.value}
                    onClick={() => {
                      setDayOfWeek(d.value);
                      emitChange(preset, hour, minute, d.value, dayOfMonth, customCron);
                    }}
                  >
                    {d.label}
                  </Button>
                ))}
              </div>
            </>
          )}

          {preset === "monthly" && (
            <>
              <span className="text-sm text-muted-foreground">on day</span>
              <Select
                value={dayOfMonth}
                onValueChange={(dom) => {
                  setDayOfMonth(dom);
                  emitChange(preset, hour, minute, dayOfWeek, dom, customCron);
                }}
              >
                <SelectTrigger className="w-(--sz-80px)">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  {DAYS_OF_MONTH.map((d) => (
                    <SelectItem key={d.value} value={d.value}>
                      {d.label}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </>
          )}
        </div>
      )}
      {trailing}
      {preset !== "custom" && (
        <p className={`text-xs text-muted-foreground${inline ? " basis-full" : ""}`} aria-live="polite">
          {nextLabel ?? (preview?.kind === "unavailable" ? "Preview unavailable for this schedule."
            : nextFires ? "No upcoming runs were found." : "Finding upcoming runs…")}
        </p>
      )}
    </div>
  );
}
