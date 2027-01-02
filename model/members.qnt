// MEMBERS: which group each process is in, seen from outside.
//
// Simple model. It is the contract with everyone who needs to know the members of a
// group. For each call, it says what must be true before, and what is true after.
// joining.qnt says how this is done with messages. joining_promises.qnt proves that it
// keeps this contract.
//
// THE STORY
//
// A process is in one group, or in none. The type already says this: the map has at most
// one group for each process.
//
//   process 4 joins group 1:      1 -> 1, 2 -> 1, 3 -> 2      becomes
//                                 1 -> 1, 2 -> 1, 3 -> 2, 4 -> 1
//
// WHO CALLS IT: the tree in route.qnt. That file also says when a group can change its
// members, and that the last member of a group cannot leave.
//
// WHAT HAPPENS WITHOUT A CALL: nothing.
//
// WHAT IT DOES NOT PROMISE: that a call ever ends. A join can be refused, or take any
// time. A process that has left may first have to hear this, before it can join again.
module members {
  import pezhai.* from "./pezhai"

  // ===== 1. WHAT A CALLER CAN SEE =====

  // For each process, the number of its group. A process that is in no group is not here.
  type Members = Process -> int

  // What a caller gets back: the processes in this group.
  pure def membersOf(members: Members, group: int): Set[Process] =
    members.keys().filter(process => members.get(process) == group)

  // ===== 2. THE CALLS =====
  //
  // A call that is not allowed changes nothing. A call takes time, and is finished when
  // the group has the process, or no longer has it. BEFORE must be true at that moment.

  // --- JOIN ---
  //
  // BEFORE  The process is in no group. A caller cannot know this. So the process itself
  //         refuses while it is not free.
  // AFTER   It is in this group.

  pure def canJoin(members: Members, process: Process): bool =
    not(members.keys().contains(process))

  pure def membersAfterJoin(members: Members, group: int, process: Process): Members =
    if (not(canJoin(members, process))) members else members.put(process, group)

  // --- LEAVE ---
  //
  // BEFORE  The process is in this group.
  // AFTER   It is in no group.

  pure def canLeave(members: Members, group: int, process: Process): bool =
    membersOf(members, group).contains(process)

  pure def membersAfterLeave(members: Members, group: int, process: Process): Members =
    if (not(canLeave(members, group, process))) members
    else mapWithoutKey(members, process)
}
