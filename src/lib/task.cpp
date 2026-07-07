// Explicit template instantiations
#include "task.h"

namespace thcoro {
    template class Task<int>;
    template class Task<void>;
    template class Task<long>;
    template class Task<double>;
    template class Task<unsigned>;
}
