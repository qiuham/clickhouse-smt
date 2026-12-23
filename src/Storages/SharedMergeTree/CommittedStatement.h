#pragma once

#include <base/types.h>

#include <vector>


namespace DB
{

/// What a statement has committed so far: a partition command can publish several times (PARTITION ALL, the parts of an ATTACH,
/// several commands of one ALTER), and an error after the first time must not make anybody repeat the statement.
class CommittedSteps
{
public:
    /// Before the commit: everything that allocates.
    size_t prepare(String what)
    {
        steps.push_back({std::move(what), false});
        return steps.size() - 1;
    }

    /// Right after the commit is proven. Only sets flags, so nothing can fail between the two.
    void setCommitted(size_t step) noexcept
    {
        steps[step].committed = true;
        any_committed = true;
    }

    bool any() const noexcept { return any_committed; }
    /// For the error: the first ones and their number.
    String describe() const;

private:
    struct Step
    {
        String what;
        bool committed = false;
    };
    std::vector<Step> steps;
    bool any_committed = false;
};

}
