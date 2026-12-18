# Changing a task's arguments

To change a task's argument type, give the new type a new versioned name
(`charge.v2`) rather than editing `charge.v1`'s. Roll it out in this order:

1. Deploy workers that register both the `charge.v1` and `charge.v2` handlers.
2. Switch producers to `charge.v2`, once every worker has the new handler.
3. Retire the `charge.v1` handler once no `charge.v1` task is queued or
   running, and none that is retained will be replayed.

A recurring schedule that names the old task follows its own order, because
`jobs::ensure_job` is last-writer-wins on the definition (it keeps the cursor and
the pause), and an old process can write the old definition back at any point
while it runs, including just before it exits:

1. Deploy workers with both the old and the new handler.
2. Roll out the new definition (`ensure_job` with the new task name).
3. Once the last process that writes the old definition has stopped, apply the new
   definition again: a deploy step that runs `ensure_job`, or a restart of any
   new-version process.
4. Retire the old handler only after old queued and replayable tasks are
   resolved, as for any versioned name.

An occurrence takes the definition stored when the materializer locks its
schedule. A cursor that is already due when the new definition commits
materializes under the new one. Occurrences materialized earlier keep the old
task name, and the old handler runs them. Startup reconciliation is safe when
every running version registers the same definition.

The stored row carries only the task name, so one name must keep one codec. A
Serde default on the old name would run old rows with a new meaning.
