// sbpipe.c
#include <linux/module.h>
#include <linux/init.h>
#include <linux/fs.h>
#include <linux/cdev.h>
#include <linux/device.h>
#include <linux/slab.h>
#include <linux/uaccess.h>
#include <linux/mutex.h>
#include <linux/wait.h>
#include <linux/poll.h>
#include <linux/minmax.h>

#define NUM_DEVS 2
#define ATOMIC_WRITE_MAX 64

static int capacity = 4096;
module_param(capacity, int, 0444);
MODULE_PARM_DESC(capacity, "Dung luong ring buffer cho moi thiet bi (mac dinh 4096)");

struct sbpipe_dev {
    char *buf;
    size_t head;
    size_t tail;
    size_t count;
    int writers;
    struct mutex lock;
    wait_queue_head_t read_q;
    wait_queue_head_t write_q;
    struct cdev cdev;
};

static dev_t sbpipe_devt;
static struct class *sbpipe_class;
static struct sbpipe_dev sbpipe_devs[NUM_DEVS];

static int sbpipe_open(struct inode *inode, struct file *filp)
{
    struct sbpipe_dev *dev = container_of(inode->i_cdev, struct sbpipe_dev, cdev);
    filp->private_data = dev;

    if (filp->f_mode & FMODE_WRITE) {
        if (mutex_lock_interruptible(&dev->lock))
            return -ERESTARTSYS;
        dev->writers++;
        mutex_unlock(&dev->lock);
    }

    /* Vo hieu hoa lseek(), tra ve -ESPIPE */
    return stream_open(inode, filp);
}

static int sbpipe_release(struct inode *inode, struct file *filp)
{
    struct sbpipe_dev *dev = filp->private_data;

    if (filp->f_mode & FMODE_WRITE) {
        mutex_lock(&dev->lock);
        dev->writers--;
        if (dev->writers == 0)
            wake_up_interruptible(&dev->read_q);
        mutex_unlock(&dev->lock);
    }
    return 0;
}

static ssize_t sbpipe_read(struct file *filp, char __user *ubuf,
                           size_t len, loff_t *ppos)
{
    struct sbpipe_dev *dev = filp->private_data;
    size_t to_read, first_chunk, second_chunk;

    if (len == 0)
        return 0;

    if (mutex_lock_interruptible(&dev->lock))
        return -ERESTARTSYS;

    while (dev->count == 0) {
        if (dev->writers == 0) {
            mutex_unlock(&dev->lock);
            return 0; /* EOF */
        }
        if (filp->f_flags & O_NONBLOCK) {
            mutex_unlock(&dev->lock);
            return -EAGAIN;
        }
        mutex_unlock(&dev->lock);

        if (wait_event_interruptible(dev->read_q,
                                     dev->count > 0 || dev->writers == 0))
            return -ERESTARTSYS;

        if (mutex_lock_interruptible(&dev->lock))
            return -ERESTARTSYS;
    }

    to_read = min(len, dev->count);
    first_chunk = min(to_read, (size_t)capacity - dev->head);
    second_chunk = to_read - first_chunk;

    if (copy_to_user(ubuf, dev->buf + dev->head, first_chunk)) {
        mutex_unlock(&dev->lock);
        return -EFAULT;
    }
    if (second_chunk > 0 &&
        copy_to_user(ubuf + first_chunk, dev->buf, second_chunk)) {
        mutex_unlock(&dev->lock);
        return -EFAULT;
    }

    /* Chi cap nhat con tro khi copy_to_user thanh cong */
    dev->head = (dev->head + to_read) % capacity;
    dev->count -= to_read;

    wake_up_interruptible(&dev->write_q);
    mutex_unlock(&dev->lock);

    return to_read;
}

static ssize_t sbpipe_write(struct file *filp, const char __user *ubuf,
                            size_t len, loff_t *ppos)
{
    struct sbpipe_dev *dev = filp->private_data;
    size_t need, free_space, to_write, first_chunk, second_chunk;

    if (len == 0)
        return 0;

    if (len <= ATOMIC_WRITE_MAX && len > capacity)
        return -EINVAL;

    need = (len <= ATOMIC_WRITE_MAX) ? len : 1;

    if (mutex_lock_interruptible(&dev->lock))
        return -ERESTARTSYS;

    while ((size_t)capacity - dev->count < need) {
        if (filp->f_flags & O_NONBLOCK) {
            mutex_unlock(&dev->lock);
            return -EAGAIN;
        }
        mutex_unlock(&dev->lock);

        if (wait_event_interruptible(dev->write_q,
                                     (size_t)capacity - dev->count >= need))
            return -ERESTARTSYS;

        if (mutex_lock_interruptible(&dev->lock))
            return -ERESTARTSYS;
    }

    free_space = (size_t)capacity - dev->count;
    to_write = (len <= ATOMIC_WRITE_MAX) ? len : min(len, free_space);

    first_chunk = min(to_write, (size_t)capacity - dev->tail);
    second_chunk = to_write - first_chunk;

    if (copy_from_user(dev->buf + dev->tail, ubuf, first_chunk)) {
        mutex_unlock(&dev->lock);
        return -EFAULT;
    }
    if (second_chunk > 0 &&
        copy_from_user(dev->buf, ubuf + first_chunk, second_chunk)) {
        mutex_unlock(&dev->lock);
        return -EFAULT;
    }

    /* Chi cap nhat con tro khi copy_from_user thanh cong */
    dev->tail = (dev->tail + to_write) % capacity;
    dev->count += to_write;

    wake_up_interruptible(&dev->read_q);
    mutex_unlock(&dev->lock);

    return to_write;
}

static __poll_t sbpipe_poll(struct file *filp, poll_table *wait)
{
    struct sbpipe_dev *dev = filp->private_data;
    __poll_t mask = 0;

    poll_wait(filp, &dev->read_q, wait);
    poll_wait(filp, &dev->write_q, wait);

    mutex_lock(&dev->lock);
    if (dev->count > 0)
        mask |= EPOLLIN | EPOLLRDNORM;
    if (dev->count < (size_t)capacity)
        mask |= EPOLLOUT | EPOLLWRNORM;
    if (dev->count == 0 && dev->writers == 0)
        mask |= EPOLLHUP;
    mutex_unlock(&dev->lock);

    return mask;
}

static const struct file_operations sbpipe_fops = {
    .owner   = THIS_MODULE,
    .open    = sbpipe_open,
    .release = sbpipe_release,
    .read    = sbpipe_read,
    .write   = sbpipe_write,
    .poll    = sbpipe_poll,
};

static int __init sbpipe_init(void)
{
    int ret, i;

    if (capacity <= 0) {
        pr_err("sbpipe: capacity phai > 0\n");
        return -EINVAL;
    }

    ret = alloc_chrdev_region(&sbpipe_devt, 0, NUM_DEVS, "sbpipe");
    if (ret < 0)
        return ret;

    sbpipe_class = class_create(THIS_MODULE, "sbpipe");
    if (IS_ERR(sbpipe_class)) {
        ret = PTR_ERR(sbpipe_class);
        goto err_unreg;
    }

    for (i = 0; i < NUM_DEVS; i++) {
        struct sbpipe_dev *dev = &sbpipe_devs[i];
        dev->buf = kmalloc(capacity, GFP_KERNEL);
        if (!dev->buf) {
            ret = -ENOMEM;
            goto err_devs;
        }
        dev->head = dev->tail = dev->count = 0;
        dev->writers = 0;
        mutex_init(&dev->lock);
        init_waitqueue_head(&dev->read_q);
        init_waitqueue_head(&dev->write_q);

        cdev_init(&dev->cdev, &sbpipe_fops);
        dev->cdev.owner = THIS_MODULE;
        ret = cdev_add(&dev->cdev, MKDEV(MAJOR(sbpipe_devt), i), 1);
        if (ret < 0) {
            kfree(dev->buf);
            goto err_devs;
        }

        if (IS_ERR(device_create(sbpipe_class, NULL,
                                 MKDEV(MAJOR(sbpipe_devt), i), NULL,
                                 "sbpipe%d", i))) {
            cdev_del(&dev->cdev);
            kfree(dev->buf);
            ret = -ENOMEM;
            goto err_devs;
        }
    }

    pr_info("sbpipe: da nap thanh cong (major=%d, capacity=%d)\n",
            MAJOR(sbpipe_devt), capacity);
    return 0;

err_devs:
    while (--i >= 0) {
        device_destroy(sbpipe_class, MKDEV(MAJOR(sbpipe_devt), i));
        cdev_del(&sbpipe_devs[i].cdev);
        kfree(sbpipe_devs[i].buf);
    }
    class_destroy(sbpipe_class);
err_unreg:
    unregister_chrdev_region(sbpipe_devt, NUM_DEVS);
    return ret;
}

static void __exit sbpipe_exit(void)
{
    int i;
    for (i = 0; i < NUM_DEVS; i++) {
        device_destroy(sbpipe_class, MKDEV(MAJOR(sbpipe_devt), i));
        cdev_del(&sbpipe_devs[i].cdev);
        kfree(sbpipe_devs[i].buf);
    }
    class_destroy(sbpipe_class);
    unregister_chrdev_region(sbpipe_devt, NUM_DEVS);
    pr_info("sbpipe: da go module\n");
}

module_init(sbpipe_init);
module_exit(sbpipe_exit);

MODULE_LICENSE("GPL");
MODULE_AUTHOR("23020896");
MODULE_DESCRIPTION("Character device pipe driver (sbpipe)");