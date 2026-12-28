use std::convert::identity as ConvertIdentity;
/// Resolves a Code future from the completions recorded for its nodes.
pub fn resolve(
    future: &CodeFuture,
    completions: &BTreeMap<u32, ValueOrFailure>,
) -> Result<Vec<ValueOrFailure>, ResolveError> {
    resolve_node(&future.tree, &future.deadlines, completions)
}

fn resolve_node(
    node: &DurableFuture,
    deadlines: &[u32],
    completions: &BTreeMap<u32, ValueOrFailure>,
) -> Result<Vec<ValueOrFailure>, ResolveError> {
    match node {
        DurableFuture::Completion { id } => completions
            .get(id)
            .cloned()
            .map(outcome)
            .ok_or(ResolveError::Pending)
            .and_then(ConvertIdentity),
        DurableFuture::Signal { .. } => Err(ResolveError::Pending),
        DurableFuture::All { children } => {
            let mut values = Vec::new();
            for child in children {
                values.extend(resolve_node(child, deadlines, completions)?);
            }
            Ok(values)
        }
        DurableFuture::FirstSucceeded { children } => {
            let mut first_failure = None;
            for child in children {
                match resolve_node(child, deadlines, completions) {
                    Err(ResolveError::Pending) => {}
                    Err(error @ (ResolveError::Failed(_) | ResolveError::DeadlineExceeded)) => {
                        if first_failure.is_none() {
                            first_failure = Some(error);
                        }
                    }
                    Ok(values) => return Ok(values),
                }
            }
            match first_failure {
                Some(error) => Err(error),
                None => Err(ResolveError::Pending),
            }
        }
        DurableFuture::FirstCompleted { children } => {
            if let [future, DurableFuture::Completion { id: sleep }, ..] = children.as_slice()
                && deadlines.contains(sleep)
            {
                match resolve_node(future, deadlines, completions) {
                    Err(ResolveError::Pending) => {
                        if completions.contains_key(sleep) {
                            Err(ResolveError::DeadlineExceeded)
                        } else {
                            Err(ResolveError::Pending)
                        }
                    }
                    outcome => outcome,
                }
            } else {
                for child in children {
                    match resolve_node(child, deadlines, completions) {
                        Err(ResolveError::Pending) => {}
                        outcome => return outcome,
                    }
                }
                Err(ResolveError::Pending)
            }
        }
        DurableFuture::Quorum { required, children } => {
            let mut values = Vec::new();
            let mut completed = 0usize;
            for child in children {
                if completed >= *required as usize {
                    break;
                }
                match resolve_node(child, deadlines, completions) {
                    Err(ResolveError::Pending) => {}
                    Err(error) => return Err(error),
                    Ok(child_values) => {
                        values.extend(child_values);
                        completed += 1;
                    }
                }
            }
            if completed >= *required as usize {
                Ok(values)
            } else {
                Err(ResolveError::Pending)
            }
        }
    }
}

fn outcome(result: ValueOrFailure) -> Result<Vec<ValueOrFailure>, ResolveError> {
    match result {
        ValueOrFailure::Failure(failure) => Err(ResolveError::Failed(failure)),
        ValueOrFailure::Value { .. } | ValueOrFailure::Void => Ok(vec![result]),
    }
}
/// Replays a Code closure against an optional command journal and deterministic seed.
pub fn replay_code<F>(
    run: F,
    journal: Option<Vec<CommandMessage>>,
    seed: u64,
) -> Result<CodeTrace, VmError>
where
    F: FnOnce(&mut CodeContext, &BTreeMap<String, ValueOrFailure>) -> Result<(), VmError>,
{
    let mut context = CodeContext::new(CoreVm::new(
        replay_start_message(seed),
        journal.unwrap_or_default(),
        Vec::new(),
        VmOptions::default(),
    ));
    run(&mut context, &BTreeMap::new())?;
    let mut vm = context.into_vm();
    let exit = format!("{:?}", vm.phase());
    let codec = FrameCodec::new(ServiceLimits::default());
    let mut commands = Vec::new();
    let mut digest = Sha256::new();
    let mut count = 0usize;
    while let TakeOutput::Buffer(frame) = vm.take_output() {
        let ServiceFrame::Command(message) = codec
            .decode(&frame)
            .map_err(|error| VmError::Decoder(error.to_string()))?
        else {
            continue;
        };
        let value = serde_json::to_value(&message.command)
            .map_err(|error| VmError::Decoder(error.to_string()))?;
        digest.update(
            serde_json::to_string(&message.command)
                .map_err(|error| VmError::Decoder(error.to_string()))?
                .as_bytes(),
        );
        digest.update([0]);
        commands.push(value);
        count += 1;
    }
    Ok(CodeTrace {
        commands,
        digest: format!("{count}:{}", hex::encode(digest.finalize())),
        exit,
    })
}

#[expect(
    clippy::expect_used,
    reason = "The function's established invariants are: timestamp."
)]
fn replay_start_message(seed: u64) -> StartMessage {
    let _ = PinnedProtocol::new(ProtocolVersion::V1, Default::default());
    StartMessage {
        invocation_id: "inv".into(),
        debug_id: "debug".into(),
        target: ServiceInvocationTarget {
            namespace: "default".into(),
            environment: None,
            workflow: "demo".into(),
            version: "1.0.0".into(),
            version_tag: None,
            key: "key".into(),
            handler: "run".into(),
        },
        key: "key".into(),
        known_entries: 0,
        state: Vec::new(),
        partial_state: false,
        random_seed: seed,
        idempotency_key: "id".into(),
        protocol: PinnedProtocol::new(ProtocolVersion::V1, Default::default()),
        code_revision: "rev".into(),
        deployment_id: None,
        now: chrono::DateTime::from_timestamp(1_767_262_080, 0).expect("timestamp"),
    }
}
