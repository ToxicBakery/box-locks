# Compute boxes

Run all shell commands through the box lock tools.
`box-status` lists each box, its class, its tags, its mode, and its facts (`os`, `arch`, `mem`, `slot`, and `gpus`).

- For a short local command (60 s limit), run `box-run workstation --light -- '<cmd>'`.
- Put pipes, chains, and `$(...)` inside single quotes after `--` so they run on the box.
- For builds, tests, and longer work, select the target with the rules of the next section.
- Do not connect directly with `ssh`, `scp`, or `rsync`.
- Do not run owner commands without `BOX_LEAD_ADMIN=1`.

## Select a target: do not pin a job without a reason

Do not pin a job to `workstation` only because its files are there. Copy the files that the job needs.

- Use `--need` first (for example `box-run --need arch=x86_64,mem=12g`). Name only the facts that the job needs.
- Use a class (`box-run @worker`) or a list (`box-run --any workstation,worker-01`) when box facts do not describe the need.
- Check the box facts (`os`, `arch`, `mem`, `slot`, and `gpus`) with `box-status`. A need for memory or threads compares with one slot share, or with the full box for `--exclusive`.
- Do not name more memory than the job needs, because a large value removes boxes from the selection.
- `--need mem=` only selects a box. It sets no memory limit for the job.
- Use `gpu=TYPE` (`amd`, `nvidia`, `intel`, `apple`), `gpu=any`, or `vram=SIZE` with `--need`. Both `gpu` and `vram` match on the same GPU. `vram` compares with the full memory of that GPU.
- `--need gpu=` selects a box, but it does not reserve the GPU. Two shared jobs can use one GPU at the same time. Use `--exclusive` when the job must have the GPU with no other queue job on the box.
- Make sure that the box has the correct architecture, sufficient memory, and the necessary tools.
- Before you pin a job, compare the start times: `box-queue --what-if workstation --est DUR` and `box-queue --what-if --need arch=x86_64,mem=12g --est DUR`.
- `box-run` prints a hint when a pinned request can start earlier on a different box.

Pin a job to one box only for one of these reasons:

- The job is a timed comparison with earlier results from that box.
- The job needs the hardware, a tag, or a tool that only that box has.
- The copy and a build with no cache take longer than the wait.

Copy the files with `--push` and `--pull`. The copy time counts in `--est`. Example:

```
box-run --need arch=x86_64,mem=12g --push ./:myjob-a1/ --pull myjob-a1/out/:./out/ --est 20m --wait 2h --label myjob -- 'cd ~/myjob-a1 && ./run.sh'
```

- In the command, use only paths that exist on the remote box. Your local absolute paths do not exist there.
- Make a small folder with only the necessary files, and push that folder. `--push` copies all files, also `.git`, build output, and secrets.
- A remote path with no `/` at the start is relative to the remote home folder.
- Push to a folder directly in the remote home folder. `rsync` does not make a missing parent folder, and the job then stops with `push failed`.
- Use a different folder name for each job, so that two jobs do not change the same files.
- For repeated builds of one worktree, use the same remote folder again to keep the build cache. Do not run two jobs in it at the same time.
- Use `box-cp` only for a box that you name. A class target or a `--need` target gets its box at the start of the job.
- Remove the remote folders of your work before you report.
