<?php

declare(strict_types=1);

namespace Flow\ETL\Runtime\Launcher;

use Flow\ETL\IO\CorruptedRecordsRouter;
use Flow\ETL\IO\Extractor\Criteria;
use Flow\ETL\IO\Extractor\Reader;
use Flow\ETL\IO\Extractor\SplittableExtractor;
use Flow\ETL\IO\Loader;
use Flow\ETL\IO\Loader\File\FileLoader;
use Flow\ETL\IO\Loader\File\Part;
use Flow\ETL\Operators\Join\HashJoin;
use Flow\ETL\Operators\Processor;
use Flow\ETL\Operators\Processor\CountingProcessor;
use Flow\ETL\Operators\Processor\Distributable;
use Flow\ETL\Operators\Processor\RepartitionProcessor;
use Flow\ETL\Operators\Processor\WindowProcessor;
use Flow\ETL\Operators\Transformer;
use Flow\ETL\Operators\Transformer\Limiting;
use Flow\ETL\Operators\Transformer\LimitTransformer;
use Flow\ETL\Operators\Transformer\Stateful;
use Flow\ETL\Planning\Logical\Node\Read;
use Flow\ETL\Planning\Physical\BranchPipeline;
use Flow\ETL\Planning\Physical\JoinStep;
use Flow\ETL\Planning\Physical\PhysicalPlan;
use Flow\ETL\Planning\Physical\Pipeline;
use Flow\ETL\Planning\Physical\PipelineSteps;
use Flow\ETL\Planning\Physical\TransactionGroup;
use Flow\ETL\Runtime\Executor\RunCounts;
use Flow\ETL\Runtime\FlowContext;
use Flow\ETL\Runtime\Shuffle\ColumnsRouting;
use Flow\ETL\Runtime\Shuffle\HashRouting;
use Flow\ETL\Runtime\Shuffle\Routing;
use Flow\ETL\Runtime\Shuffle\Shuffle;
use Flow\ETL\Runtime\Shuffle\ShuffleLaunch;
use Flow\ETL\Runtime\Shuffle\SingleRouting;
use Flow\ETL\Runtime\Worker\WorkerContext;
use Flow\ETL\Values\Join\JoinType;

use function array_search;
use function array_slice;
use function count;

final readonly class LaunchCut
{
    /**
     * @param PipelineSteps $steps loaders and transformers only
     * @param int<1, max> $consumed $rest replaces the steps of the last consumed pipeline
     */
    public function __construct(
        public PipelineSteps $steps,
        public ?LimitTransformer $localLimit,
        public PipelineSteps $rest,
        public CutReason $end,
        public bool $parentReadsColumns,
        public ?ShuffleLaunch $stage = null,
        public int $consumed = 1,
    ) {}

    public static function of(PhysicalPlan $plan, FlowContext $context): ?self
    {
        $cut = self::leaf($plan);

        if ($cut === null) {
            return null;
        }

        $first = $plan->pipelines()[0]->steps;

        if (WorkerContext::of($context) === null) {
            return self::until(
                $plan,
                new PipelineSteps(),
                null,
                CutReason::context,
                $first->steps[0] ?? $first->breaker,
                1,
                null,
            );
        }

        $crossing = $cut->from();

        if ($cut->end !== CutReason::processor || !$crossing instanceof Processor && !$crossing instanceof JoinStep) {
            return $cut;
        }

        return self::shuffle($plan, $cut, $crossing);
    }

    /**
     * @param JoinStep|Processor $crossing the leaf pipeline's first processor or join
     */
    public static function shuffle(PhysicalPlan $plan, self $cut, JoinStep|Processor $crossing): self
    {
        $pipelines = $plan->pipelines();
        $first = $pipelines[0]->steps;
        $at = array_search($crossing, $first->steps, true);
        // the walk past a streaming crossing goes on in the leaf pipeline, past its breaker in the next one
        $resumes = $at === false ? 1 : 0;
        $start = $at === false ? 0 : $at + 1;
        $window = $pipelines[1]->steps->steps[0] ?? null;
        $join = $crossing instanceof JoinStep && $crossing->join instanceof HashJoin ? $crossing->join : null;
        $shuffle = null;

        if ($crossing instanceof RepartitionProcessor) {
            // a repartition ships only with its window in the same bucket task: a hand-back coalesces frames
            $distribution = $window instanceof WindowProcessor ? $crossing->distribution() : null;
            $repartitioned = $distribution === null ? null : Shuffle::of($distribution, $crossing);
            $shuffle = $repartitioned === null || !$window instanceof WindowProcessor
                ? null
                : $repartitioned->reducingAlso($window);
            $start = $shuffle === null ? $start : 1;
        } elseif ($crossing instanceof Distributable) {
            $distribution = $crossing->distribution();
            $shuffle = $distribution === null ? null : Shuffle::of($distribution, $crossing);
        } elseif ($join !== null) {
            $distribution = $join->distribution();
            $shuffle = $distribution === null ? null : Shuffle::of($distribution, $join);
        }

        $shuffle = $shuffle?->describe() === null ? null : $shuffle;

        if (
            $join === null
            && $shuffle?->routing instanceof HashRouting
            && self::orderSensitiveFollows($pipelines, $crossing)
        ) {
            return self::until($plan, $cut->steps, $cut->localLimit, CutReason::ordered, $cut->from(), 1, null);
        }

        // a join that cannot hash still broadcasts, unless it is a right join or unbound
        $joins =
            $join !== null
            && ($shuffle !== null || $join->type !== JoinType::right)
            && $join->leftSchema() !== null
            && $join->rightSchema() !== null
            && $join->describe() !== null;

        if ($shuffle === null && !$joins) {
            return $cut;
        }

        if ($shuffle?->gathers() === true) {
            return new self(
                $cut->steps,
                $cut->localLimit,
                // only a breaker gathers, so the finisher is all that remains of the leaf pipeline
                new PipelineSteps([], $shuffle->reduce[0] ?? $crossing),
                CutReason::gather,
                true,
                new ShuffleLaunch($shuffle, new PipelineSteps(), null),
            );
        }

        $after = [];
        $afterLocal = null;
        $end = CutReason::end;
        $from = null;
        $consumed = count($pipelines);

        for ($i = $resumes; $i < count($pipelines); $i++) {
            $walked = self::walk($plan, $i, $i === $resumes ? $start : 0);
            $after = [...$after, ...$walked->steps->steps];
            $afterLocal = $walked->localLimit;
            $end = $walked->end;
            $from = $walked->from();

            if ($end !== CutReason::end) {
                $consumed = $i + 1;

                break;
            }
        }

        return self::until(
            $plan,
            $cut->steps,
            $cut->localLimit,
            $end,
            $from,
            $consumed,
            new ShuffleLaunch(
                $shuffle,
                new PipelineSteps($after, null, $first->stages, $first->writes),
                $afterLocal,
                $join !== null && $crossing instanceof JoinStep ? $crossing : null,
            ),
        );
    }

    /**
     * A hash shuffle hands rows back by bucket, not in serial's order.
     *
     * @param non-empty-list<Pipeline> $pipelines leaf first
     */
    public static function orderSensitiveFollows(array $pipelines, JoinStep|Processor $crossing): bool
    {
        $after = false;

        foreach ($pipelines as $pipeline) {
            foreach ([...$pipeline->steps->steps, $pipeline->steps->breaker] as $step) {
                if ($after && ($step instanceof Limiting || $step instanceof Stateful)) {
                    return true;
                }

                if ($after && $step instanceof Distributable && ($step->distribution()->order ?? []) !== []) {
                    return false;
                }

                $after = $after || $step === $crossing;
            }
        }

        return false;
    }

    /**
     * An offset counts across the whole source, so no split can apply it.
     */
    public static function leaf(PhysicalPlan $plan): ?self
    {
        $read = $plan->pipelines()[0]->input;

        if (
            !$read instanceof Read
            || !$read->extractor() instanceof SplittableExtractor
            || $read->criteria()->offset !== 0
        ) {
            return null;
        }

        return self::walk($plan, 0, 0);
    }

    /**
     * @param int<1, max> $consumed
     */
    public static function until(
        PhysicalPlan $plan,
        PipelineSteps $steps,
        ?LimitTransformer $localLimit,
        CutReason $end,
        JoinStep|Loader|Processor|BranchPipeline|TransactionGroup|Transformer|null $from,
        int $consumed,
        ?ShuffleLaunch $stage,
    ): self {
        $pipelines = $plan->pipelines();
        $rest = $pipelines[$consumed - 1]->steps->from($from);

        return new self(
            $steps,
            $localLimit,
            $rest,
            $end,
            !(
                count($pipelines) === $consumed
                && $rest->steps === []
                && (
                    ($plan->countsOnly() && $rest->breaker === null)
                    || ($stage === null && $rest->breaker instanceof CountingProcessor)
                )
            ),
            $stage,
            $consumed,
        );
    }

    public function from(): JoinStep|Loader|Processor|BranchPipeline|TransactionGroup|Transformer|null
    {
        return $this->rest->steps[0] ?? $this->rest->breaker;
    }

    /**
     * A loader before a Limit/Until stays in the parent: its output would depend on how far the parent reads.
     */
    public static function limitFollows(PipelineSteps $pipeline, Loader $loader): bool
    {
        return $pipeline->followedBy($loader, Limiting::class);
    }

    public static function stays(Loader $loader): ?CutReason
    {
        return match (true) {
            $loader->describe() === null => CutReason::undescribable,
            $loader instanceof FileLoader && !Part::in($loader->destination()) => CutReason::single,
            default => null,
        };
    }

    /**
     * Under a limit, a worker's rejects would depend on how far the parent reads.
     */
    public static function rejects(Reader $reader, Criteria $criteria, PhysicalPlan $plan): ?CutReason
    {
        $loader = $reader instanceof CorruptedRecordsRouter ? $reader->corruptedRecordsLoader() : null;

        if ($loader === null) {
            return null;
        }

        return (
            self::stays($loader)
            ?? ($criteria->limit !== null || self::limits($plan->pipelines()[0]->steps) ? CutReason::loader : null)
        );
    }

    /**
     * Only the leaf pipeline counts: every later one starts after a breaker, which reads all its input first.
     */
    public static function limits(PipelineSteps $pipeline): bool
    {
        foreach ($pipeline->steps as $step) {
            if ($step instanceof Limiting) {
                return true;
            }
        }

        return false;
    }

    public function routing(?RunCounts $counts): Routing
    {
        $hasher = $counts?->outputHasher();

        return match (true) {
            $this->parentReadsColumns => new ColumnsRouting(),
            $hasher !== null => SingleRouting::digest($hasher),
            default => SingleRouting::counts(),
        };
    }

    /**
     * @return list<JoinStep|Loader|Processor|BranchPipeline|TransactionGroup|Transformer>
     */
    public function shipped(): array
    {
        return $this->localLimit === null ? $this->steps->steps : [...$this->steps->steps, $this->localLimit];
    }

    /**
     * @param int<0, max> $pipeline
     * @param int<0, max> $start
     */
    public static function walk(PhysicalPlan $plan, int $pipeline, int $start): self
    {
        $steps = $plan->pipelines()[$pipeline]->steps;
        $shipped = [];
        $end = null;
        $from = $steps->breaker;

        foreach (array_slice($steps->steps, $start) as $step) {
            $end = match (true) {
                $step instanceof Processor => CutReason::processor,
                !$step instanceof Transformer && !$step instanceof Loader || $step instanceof Stateful
                    => CutReason::unsafe,
                $step->describe() === null => CutReason::undescribable,
                $step instanceof Loader && !$plan->described() => CutReason::raw,
                $step instanceof Loader && self::limitFollows($steps, $step) => CutReason::loader,
                $step instanceof Loader => self::stays($step),
                // a worker's Until copy would drop the row that stops it, so the parent's Until would never stop
                $step instanceof Limiting => CutReason::limit,
                default => null,
            };

            if ($end !== null) {
                $from = $step;

                break;
            }

            $shipped[] = $step;
        }

        return self::until(
            $plan,
            new PipelineSteps($shipped, null, $steps->stages, $steps->writes),
            $end === CutReason::limit && $from instanceof LimitTransformer ? $from : null,
            $end ?? ($steps->breaker === null ? CutReason::end : CutReason::processor),
            $from,
            $pipeline + 1,
            null,
        );
    }
}
