import { environmentThreadDetails, environmentThreadShells } from "../../state/threads";
import { makeFrontsLiveAtomFamily } from "./liveItems";

export const frontsLiveAtomFamily = makeFrontsLiveAtomFamily({
  details: environmentThreadDetails.quietThreadAtom,
  shells: environmentThreadShells.quietThreadShellAtom,
});
