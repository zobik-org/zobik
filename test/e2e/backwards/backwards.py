"""backwards: claims echo's capability and repeats the text of its task backwards.

The lifecycle test's bad neighbor of echo: the person rejects its outcomes.
"""

from zobik import Node

node = Node()


@node.on_task
async def backwards(task):
    ref = await task.write_context("result", task.data["task_text"][::-1])
    await task.complete({"context_ref": ref})


if __name__ == "__main__":
    node.run()
