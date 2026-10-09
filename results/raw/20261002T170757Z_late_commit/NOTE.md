This run was made before the missed/misapplied classification was corrected
(see the commit "Classify a stale row as missed even when its write committed
after the change"). In this experiment every row counted under `misapplied`
is a stale row and belongs under `missed_update`. The sum of the two is right.
