  it("keeps created cards at their tool boundaries when saved prose moves to another question", async () => {
            finalResponse={{ id: "answer", kind: "message", author: "agent", text: "The tasks are ready.", channel: "final" }} />
      expect(slot.querySelectorAll(".coordinator-created-task")).toHaveLength(0);
      expect(rows[1].querySelector('a[href="/issues/first"]')?.textContent).toContain("Created first");
      expect(rows[3].querySelector('a[href="/issues/second"]')?.textContent).toContain("Created second");
      expect(slot.textContent).toContain("The tasks are ready.");
