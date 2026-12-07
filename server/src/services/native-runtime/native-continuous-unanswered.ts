    // Serialize issue ownership without blocking a run event writer's FK KEY SHARE.
      eq(issues.companyId, scope.companyId))).for("no key update");
