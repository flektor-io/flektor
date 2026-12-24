use super::*;

#[async_trait]
impl ExecutionClaimsAndGatesStore for VolatileExecutionStore {
    async fn claim(
        &self,
        _context: &NodeContext,
        request: NodeClaimRequest,
    ) -> Result<Option<NodeClaim>, CoreError> {
        let claim = self
            .claims
            .with_execution(&request.execution, true, |claims| {
                self.views
                    .with_entry(&request.execution, false, |stored| {
                        let Some(view) = stored.as_mut() else {
                            return Ok(None);
                        };
                        if view.state.pending_gate().is_some_and(|gate| gate.is_held()) {
                            return Err(CoreError::PendingGateNotAdmissible);
                        }
                        let control_step = view.control.try_runs.values().any(|try_run| {
                            try_run.body_descriptors.iter().any(|descriptor| {
                                descriptor
                                    .get("id")
                                    .and_then(Value::as_str)
                                    .is_some_and(|id| id == request.node)
                            }) || try_run
                                .compensations
                                .iter()
                                .any(|compensation| compensation.node == request.node)
                                || try_run.finally_descriptors.iter().any(|descriptor| {
                                    descriptor
                                        .get("id")
                                        .and_then(Value::as_str)
                                        .is_some_and(|id| id == request.node)
                                })
                                || (try_run.finished && try_run.parent_node == request.node)
                        });
                        let eligible = view.nodes.get(&request.node).is_some_and(|node| {
                            matches!(node.status, NodeStatus::Pending | NodeStatus::Running)
                        }) || view
                            .pending_invocations
                            .values()
                            .any(|invocation_id| invocation_id == &request.invocation_id)
                            || control_step
                            || view
                                .control
                                .stream_runs
                                .values()
                                .any(|run| run.accepts_jobs_of(&request.node));
                        if !eligible {
                            return Ok(None);
                        }
                        if claims
                            .get(&request.invocation_id)
                            .is_some_and(|claim| claim.expires_at > request.now)
                        {
                            return Ok(None);
                        }
                        claims.remove(&request.invocation_id);
                        let previous_fence = self
                            .fencing_counter
                            .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                                Some(current.saturating_add(1).max(1))
                            })
                            .unwrap_or(u64::MAX);
                        let fencing_token = FencingToken(previous_fence.saturating_add(1).max(1));
                        let expires_at = request
                            .now
                            .checked_add_signed(
                                ChronoDuration::from_std(request.lease_duration)
                                    .unwrap_or_default(),
                            )
                            .unwrap_or(request.now);
                        let claim = NodeClaim {
                            execution: request.execution.clone(),
                            node: request.node.clone(),
                            invocation_id: request.invocation_id.clone(),
                            generation: request.generation,
                            owner_id: request.owner_id.clone(),
                            engine_instance_id: request.engine_instance_id.clone(),
                            engine_epoch: request.engine_epoch,
                            fencing_token,
                            expires_at,
                        };
                        claims.insert(claim.invocation_id.clone(), claim.clone());
                        let mut persisted = view
                            .state
                            .get(STATE_CLAIMS)
                            .and_then(Value::as_object)
                            .cloned()
                            .unwrap_or_default();
                        persisted.insert(
                            claim.invocation_id.clone(),
                            serde_json::to_value(&claim).map_err(|error| CoreError::Message {
                                message: error.to_string(),
                            })?,
                        );
                        view.state
                            .insert(STATE_CLAIMS.into(), Value::Object(persisted));
                        Ok(Some(claim))
                    })
                    .unwrap_or(Ok(None))
            })
            .ok_or(CoreError::ExecutionConflict)??;
        Ok(claim)
    }

    async fn renew_claim(
        &self,
        _context: &NodeContext,
        request: NodeClaimRenewal,
    ) -> Result<Option<NodeClaim>, CoreError> {
        let Some(claim) = self
            .claims
            .with_execution(&request.execution, false, |claims| {
                let claim = claims.get_mut(&request.invocation_id)?;
                if claim.owner_id != request.owner_id
                    || claim.engine_instance_id != request.engine_instance_id
                    || claim.engine_epoch != request.engine_epoch
                    || claim.fencing_token != request.fencing_token
                {
                    return None;
                }
                claim.expires_at = request
                    .now
                    .checked_add_signed(
                        ChronoDuration::from_std(request.lease_duration).unwrap_or_default(),
                    )
                    .unwrap_or(request.now);
                Some(claim.clone())
            })
            .flatten()
        else {
            return Ok(None);
        };
        Ok(Some(claim))
    }

    async fn release_claim(
        &self,
        _context: &NodeContext,
        request: NodeClaimRelease,
    ) -> Result<(), CoreError> {
        self.claims
            .with_execution(&request.execution, false, |claims| {
                if claims.get(&request.invocation_id).is_some_and(|claim| {
                    claim.owner_id == request.owner_id
                        && claim.engine_instance_id == request.engine_instance_id
                        && claim.engine_epoch == request.engine_epoch
                        && claim.fencing_token == request.fencing_token
                }) {
                    claims.remove(&request.invocation_id);
                }
            });
        Ok(())
    }

    async fn active_claims_for_execution(
        &self,
        _context: &NodeContext,
        execution: &ExecutionRef,
        now: DateTime<Utc>,
    ) -> Result<Vec<NodeClaim>, CoreError> {
        Ok(self
            .claims
            .with_execution(execution, false, |claims| {
                claims
                    .values()
                    .filter(|claim| claim.expires_at > now)
                    .cloned()
                    .collect()
            })
            .unwrap_or_default())
    }

    async fn hold_pending_gate(
        &self,
        _context: &NodeContext,
        request: PendingGateHoldRequest,
    ) -> Result<PendingGateReceipt, CoreError> {
        let (_event_views, receipt, duplicate): (
            Option<(ExecutionView, ExecutionView)>,
            PendingGateReceipt,
            bool,
        ) = self
            .claims
            .with_execution(&request.execution, true, |claims| {
                self.views
                    .with_entry(&request.execution, false, |stored| {
                        let view = stored.as_mut().ok_or(CoreError::ExecutionNotFound)?;
                        if view.metadata.namespace != request.scope.namespace
                            || view.metadata.environment != request.scope.environment
                        {
                            return Err(CoreError::ScopeNotFound);
                        }
                        if let Some(receipt) = Self::pending_gate_command(
                            view,
                            "hold",
                            &request.gate_id,
                            &request.idempotency_key,
                        )? {
                            #[cfg(any(test, feature = "testing"))]
                            let event_views = {
                                let current = view.clone();
                                Some((current.clone(), current))
                            };
                            #[cfg(not(any(test, feature = "testing")))]
                            let event_views = None;
                            return Ok((event_views, receipt, true));
                        }
                        if !claims.is_empty()
                            || view
                                .state
                                .get(STATE_CLAIMS)
                                .and_then(Value::as_object)
                                .is_some_and(|claims| !claims.is_empty())
                        {
                            return Err(CoreError::PendingGateNotAdmissible);
                        }
                        if let Some(gate) = view.state.pending_gate()
                            && gate.is_held()
                        {
                            return Err(CoreError::ExecutionConflict);
                        }
                        let expected_revision = i64::try_from(request.expected_revision)
                            .map_err(|_| CoreError::ExecutionConflict)?;
                        if view.revision != expected_revision {
                            return Err(CoreError::ExecutionConflict);
                        }
                        let revision = request
                            .expected_revision
                            .checked_add(1)
                            .ok_or(CoreError::ExecutionConflict)?;
                        let gate = PendingGate::held(
                            request.gate_id.clone(),
                            request.execution.clone(),
                            request.scope,
                            request.reason,
                            revision,
                            request.now,
                        )?;
                        #[cfg(any(test, feature = "testing"))]
                        let before = view.clone();
                        view.revision =
                            i64::try_from(revision).map_err(|_| CoreError::ExecutionConflict)?;
                        view.state.set_pending_gate(Some(&gate));
                        view.timeline_mut().push(TimelineEntry {
                            kind: EventKind::PendingGateHeld,
                            node_id: "__flektor_pending_gate".into(),
                            at: request.now,
                            matched_trigger: Map::from_iter([
                                ("gateId".into(), Value::String(gate.gate_id.clone())),
                                ("reason".into(), Value::String(gate.reason.clone())),
                            ])
                            .into(),
                            ..TimelineEntry::default()
                        });
                        view.timeline_boundary =
                            Some(TimelineBoundary::from_timeline(&view.timeline));
                        let receipt = PendingGateReceipt {
                            gate,
                            duplicate: false,
                        };
                        Self::record_pending_gate_command(
                            view,
                            "hold",
                            &request.gate_id,
                            &request.idempotency_key,
                            receipt.clone(),
                        )?;
                        #[cfg(any(test, feature = "testing"))]
                        let event_views = Some((before, view.clone()));
                        #[cfg(not(any(test, feature = "testing")))]
                        let event_views = None;
                        Ok((event_views, receipt, false))
                    })
                    .ok_or(CoreError::ExecutionNotFound)?
            })
            .ok_or(CoreError::ExecutionNotFound)??;
        if !duplicate {
            #[cfg(any(test, feature = "testing"))]
            if let Some((before, after)) = _event_views {
                self.append_pending_gate_event(
                    before,
                    after,
                    EventKind::PendingGateHeld,
                    request.now,
                );
            }
        }
        Ok(receipt)
    }

    async fn release_pending_gate(
        &self,
        _context: &NodeContext,
        request: PendingGateReleaseRequest,
    ) -> Result<PendingGateReceipt, CoreError> {
        let (_event_views, receipt, duplicate): (
            Option<(ExecutionView, ExecutionView)>,
            PendingGateReceipt,
            bool,
        ) = self
            .views
            .with_entry(&request.execution, false, |stored| {
                let view = stored.as_mut().ok_or(CoreError::ExecutionNotFound)?;
                if view.metadata.namespace != request.scope.namespace
                    || view.metadata.environment != request.scope.environment
                {
                    return Err(CoreError::ScopeNotFound);
                }
                if let Some(receipt) = Self::pending_gate_command(
                    view,
                    "release",
                    &request.gate_id,
                    &request.idempotency_key,
                )? {
                    #[cfg(any(test, feature = "testing"))]
                    let event_views = {
                        let current = view.clone();
                        Some((current.clone(), current))
                    };
                    #[cfg(not(any(test, feature = "testing")))]
                    let event_views = None;
                    return Ok((event_views, receipt, true));
                }
                let current = view
                    .state
                    .pending_gate()
                    .ok_or(CoreError::ExecutionConflict)?;
                if !current.is_held()
                    || current.gate_id != request.gate_id
                    || !current.matches_scope(&request.scope)
                {
                    return Err(CoreError::ExecutionConflict);
                }
                let expected_revision = i64::try_from(request.expected_revision)
                    .map_err(|_| CoreError::ExecutionConflict)?;
                if view.revision != expected_revision
                    || current.revision != request.expected_revision
                {
                    return Err(CoreError::ExecutionConflict);
                }
                let revision = request
                    .expected_revision
                    .checked_add(1)
                    .ok_or(CoreError::ExecutionConflict)?;
                #[cfg(any(test, feature = "testing"))]
                let before = view.clone();
                let gate = current.release(revision, request.now)?;
                view.revision =
                    i64::try_from(revision).map_err(|_| CoreError::ExecutionConflict)?;
                view.state.set_pending_gate(Some(&gate));
                view.timeline_mut().push(TimelineEntry {
                    kind: EventKind::PendingGateReleased,
                    node_id: "__flektor_pending_gate".into(),
                    at: request.now,
                    matched_trigger: Map::from_iter([(
                        "gateId".into(),
                        Value::String(gate.gate_id.clone()),
                    )])
                    .into(),
                    ..TimelineEntry::default()
                });
                view.timeline_boundary = Some(TimelineBoundary::from_timeline(&view.timeline));
                let receipt = PendingGateReceipt {
                    gate,
                    duplicate: false,
                };
                Self::record_pending_gate_command(
                    view,
                    "release",
                    &request.gate_id,
                    &request.idempotency_key,
                    receipt.clone(),
                )?;
                #[cfg(any(test, feature = "testing"))]
                let event_views = Some((before, view.clone()));
                #[cfg(not(any(test, feature = "testing")))]
                let event_views = None;
                Ok((event_views, receipt, false))
            })
            .ok_or(CoreError::ExecutionNotFound)??;
        if !duplicate {
            #[cfg(any(test, feature = "testing"))]
            if let Some((before, after)) = _event_views {
                self.append_pending_gate_event(
                    before,
                    after,
                    EventKind::PendingGateReleased,
                    request.now,
                );
            }
        }
        Ok(receipt)
    }
}
